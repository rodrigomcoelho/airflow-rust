//! Non-local DAG bundles: refresh scheduling beside the parse loop and the bundle child.
//!
//! `LocalDagBundle` never reaches this module: its path is the configured folder and the native
//! walker reads it directly. Another bundle class (Git, S3, a user class) is provider code and
//! runs in one long-lived Python child (`scripts/dagproc_child.py`, `bundle-refresh`), which
//! initializes or refreshes the bundle and reports its working copy and version. This module
//! decides which bundle is due, keeps the last good copy while a call fails, and never makes the
//! parse loop wait for the child: requests go to one serial runner task, results are collected
//! at the start of a later pass.
//!
//! The child protocol is the dag-processor pool protocol (line-delimited JSON, startup line,
//! stdout isolated by the child). Every request here carries an `id` the child echoes back; an
//! answer with the wrong id is a protocol error and the child is killed. A child is never
//! reused after a timeout, a crash or a protocol error: the next request starts a fresh one, and
//! the parent drops any cached state of the old one.
//!
//! Limits are ours, not the reference's: `RUST_DAGPROC_BUNDLE_INIT_TIMEOUT` (default 600 s,
//! the first clone of a large repository can take minutes) and `RUST_DAGPROC_BUNDLE_REFRESH_TIMEOUT`
//! (default 120 s). The child is stopped after 60 s without a request, so an installation with
//! provider bundles pays one interpreter start per refresh cycle, not a resident process.

use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::process::Stdio;
use std::time::{Duration, Instant};

use airflow_bundle::BundleSpec;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::mpsc;
use tokio::task::JoinHandle;

use crate::port::{Worker, kill_worker, password_free, spawn_worker_grouped};

/// The child is stopped after this long without a request.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
/// Backoff ceiling for a bundle that keeps failing.
const MAX_RETRY_DELAY: f64 = 600.0;
/// The retry delay never drops below this, so a broken remote is not hammered every pass.
const MIN_RETRY_DELAY: f64 = 5.0;

/// One bundle as this process last saw it.
#[derive(Default)]
struct BundleState {
    /// Working copy returned by the child; absent until the first successful call.
    local_root: Option<PathBuf>,
    version: Option<String>,
    version_data: Option<Value>,
    supports_versioning: bool,
    refresh_interval: f64,
    last_attempt: Option<Instant>,
    retry_at: Option<Instant>,
    failures: u32,
    in_flight: bool,
    /// The next call may clear leftover git locks: it is the first one of this process (a crash
    /// may have left them) or the previous one was killed.
    recover: bool,
    last_error: Option<String>,
    last_error_log: Option<Instant>,
}

/// What the child reported for one bundle.
#[derive(Debug, Clone, Deserialize)]
pub struct Refresh {
    pub path: String,
    #[serde(default)]
    pub version: Option<String>,
    #[serde(default)]
    pub version_data: Option<Value>,
    #[serde(default)]
    pub supports_versioning: bool,
    #[serde(default)]
    pub refresh_interval: f64,
}

struct Request {
    id: u64,
    bundle: String,
    recover: bool,
    timeout: Duration,
}

struct Finished {
    bundle: String,
    outcome: Result<Refresh, String>,
    /// The child was killed (timeout, crash, protocol error): its state cannot be trusted.
    killed: bool,
}

/// Per-process bundle state and the serial child runner.
pub struct BundleRefreshes {
    states: HashMap<String, BundleState>,
    requests: Option<mpsc::UnboundedSender<Request>>,
    finished: mpsc::UnboundedReceiver<Finished>,
    runner: Option<JoinHandle<()>>,
    child: Vec<String>,
    initialize_timeout: Duration,
    refresh_timeout: Duration,
    default_refresh_interval: f64,
    check_interval: f64,
    idle_timeout: Duration,
    last_check: Option<Instant>,
    next_id: u64,
    /// `[dag_processor] stale_bundle_cleanup_interval`; `None` turns the cleanup off.
    pub cleanup_interval: Option<Duration>,
    last_cleanup: Option<Instant>,
    cleanup: Option<JoinHandle<()>>,
}

impl BundleRefreshes {
    pub fn new(
        child: Vec<String>,
        initialize_timeout: Duration,
        refresh_timeout: Duration,
        default_refresh_interval: f64,
        check_interval: f64,
    ) -> Self {
        let (_requests, finished) = mpsc::unbounded_channel();
        Self {
            states: HashMap::new(),
            requests: None,
            finished,
            runner: None,
            child,
            initialize_timeout,
            refresh_timeout,
            default_refresh_interval,
            check_interval,
            idle_timeout: IDLE_TIMEOUT,
            last_check: None,
            next_id: 1,
            cleanup_interval: None,
            last_cleanup: None,
            cleanup: None,
        }
    }

    /// `_cleanup_stale_bundle_versions`: Airflow's own cleanup, which skips a checkout whose
    /// `BundleVersionLock` somebody holds. Without a versioned bundle it has nothing to do, so
    /// no interpreter is started.
    fn clean_stale_versions(&mut self, specs: &[BundleSpec]) {
        let Some(interval) = self.cleanup_interval else {
            return;
        };
        if !specs.iter().any(|spec| spec.supports_versioning)
            || self.last_cleanup.is_some_and(|at| at.elapsed() < interval)
            || self.cleanup.as_ref().is_some_and(|run| !run.is_finished())
        {
            return;
        }
        let Some((program, arguments)) = self.child.split_first() else {
            return;
        };
        let mut command = tokio::process::Command::new(program);
        // Its own group and no kill on drop: a stop must not leave half a checkout behind.
        command
            .args(arguments)
            .arg("--cleanup-bundles")
            .stdin(Stdio::null())
            .stdout(std::io::stderr())
            .process_group(0);
        self.last_cleanup = Some(Instant::now());
        self.cleanup = Some(tokio::spawn(async move {
            match command.status().await {
                Ok(status) if status.success() => {}
                Ok(status) => eprintln!("airflow-dagproc: stale bundle cleanup: {status}"),
                Err(err) => eprintln!("airflow-dagproc: stale bundle cleanup: {err}"),
            }
        }));
    }

    /// The working copy of a bundle, or `None` when a non-local bundle has not been fetched yet.
    pub fn path_for(&self, spec: &BundleSpec) -> Option<String> {
        if airflow_bundle::is_local(spec) {
            return Some(spec.path.clone());
        }
        self.states
            .get(&spec.name)
            .and_then(|state| state.local_root.as_ref())
            .map(|path| path.to_string_lossy().into_owned())
    }

    /// The version to record for files of this bundle, with its manifest: `(None, None)` for a
    /// local bundle and for one without versions (`manager.py:939-972`).
    pub fn version(&self, name: &str) -> (Option<String>, Option<Value>) {
        self.states
            .get(name)
            .filter(|state| state.supports_versioning)
            .map(|state| (state.version.clone(), state.version_data.clone()))
            .unwrap_or_default()
    }

    /// Whether the child is working on this bundle right now. Its folder may be rewritten
    /// (git reset removes and recreates files, S3 sync deletes), so the walker must keep the
    /// previous list instead of reading a half-updated tree.
    pub fn in_flight(&self, name: &str) -> bool {
        self.states.get(name).is_some_and(|state| state.in_flight)
    }

    /// Whether a file may be parsed now: a file that vanished while its bundle is being
    /// refreshed is not an import error, it is a file the refresh is rewriting.
    pub fn file_ready(&self, bundle: &str, path: &std::path::Path) -> bool {
        !self.in_flight(bundle) || path.exists()
    }

    /// Queue every bundle that is due, at most one call per bundle. Returns immediately: the
    /// child runs in the runner task.
    pub fn tick(&mut self, specs: &[BundleSpec]) {
        self.clean_stale_versions(specs);
        let now = Instant::now();
        if self
            .last_check
            .is_some_and(|last| last.elapsed().as_secs_f64() < self.check_interval)
        {
            return;
        }
        self.last_check = Some(now);
        let names: HashSet<&str> = specs.iter().map(|spec| spec.name.as_str()).collect();
        self.states.retain(|name, _| names.contains(name.as_str()));
        // Order: never-tried bundles, then the ones that worked, then the ones that failed
        // lately (their retry time first). A bundle that hangs therefore cannot starve a
        // healthy one that became due at the same moment.
        let mut due: Vec<(bool, Instant, usize, String)> = Vec::new();
        for (order, spec) in specs.iter().enumerate() {
            if airflow_bundle::is_local(spec) {
                continue;
            }
            let state = self
                .states
                .entry(spec.name.clone())
                .or_insert_with(|| BundleState {
                    recover: true,
                    ..Default::default()
                });
            if let Some(interval) = spec.refresh_interval
                && interval > 0.0
            {
                state.refresh_interval = interval;
            } else if state.refresh_interval <= 0.0 {
                state.refresh_interval = self.default_refresh_interval;
            }
            state.supports_versioning |= spec.supports_versioning;
            if state.in_flight || state.retry_at.is_some_and(|retry| retry > now) {
                continue;
            }
            let ready = state
                .last_attempt
                .is_none_or(|at| at.elapsed().as_secs_f64() >= state.refresh_interval);
            if !ready {
                continue;
            }
            due.push((
                state.failures > 0,
                state.retry_at.unwrap_or(now),
                order,
                spec.name.clone(),
            ));
        }
        due.sort();
        for (_, _, _, name) in due {
            let Some(state) = self.states.get_mut(&name) else {
                continue;
            };
            state.in_flight = true;
            state.last_attempt = Some(now);
            let timeout = if state.local_root.is_none() {
                self.initialize_timeout
            } else {
                self.refresh_timeout
            };
            let request = Request {
                id: self.next_id,
                bundle: name.clone(),
                recover: state.recover,
                timeout,
            };
            self.next_id += 1;
            self.ensure_runner();
            let sent = self
                .requests
                .as_ref()
                .is_some_and(|requests| requests.send(request).is_ok());
            if !sent && let Some(state) = self.states.get_mut(&name) {
                state.in_flight = false;
            }
        }
    }

    fn ensure_runner(&mut self) {
        if self.runner.is_some() {
            return;
        }
        let (requests, request_rx) = mpsc::unbounded_channel();
        let (finished_tx, finished_rx) = mpsc::unbounded_channel();
        self.requests = Some(requests);
        self.finished = finished_rx;
        let child = self.child.clone();
        let idle_timeout = self.idle_timeout;
        self.runner = Some(tokio::spawn(run_child(
            child,
            request_rx,
            finished_tx,
            idle_timeout,
        )));
    }

    /// Apply finished calls. Returns the bundles whose cached walk the caller must drop (a new
    /// version, or any refresh of a bundle without versions); the parsed state is kept.
    pub fn collect(&mut self) -> Vec<String> {
        let mut changed = Vec::new();
        while let Ok(finished) = self.finished.try_recv() {
            let Some(state) = self.states.get_mut(&finished.bundle) else {
                continue;
            };
            state.in_flight = false;
            match finished.outcome {
                Ok(refresh) => {
                    let previous = state.version.clone();
                    state.local_root = Some(PathBuf::from(&refresh.path));
                    state.version = refresh.version.clone();
                    state.version_data = refresh.version_data.clone();
                    state.supports_versioning = refresh.supports_versioning;
                    if refresh.refresh_interval > 0.0 {
                        state.refresh_interval = refresh.refresh_interval;
                    }
                    state.failures = 0;
                    state.retry_at = None;
                    state.recover = false;
                    state.last_error = None;
                    // A versioned bundle only changes when its version moves; a bundle
                    // without versions (S3) can rewrite its files under the same path, so its
                    // walk is dropped after every refresh. The parsed state stays: the stat
                    // and hash comparison finds the files that really changed.
                    if previous != state.version || !state.supports_versioning {
                        changed.push(finished.bundle.clone());
                    }
                }
                Err(message) => {
                    state.recover = finished.killed;
                    state.failures += 1;
                    // Back off from a fixed base, not from refresh_interval: a broken remote is
                    // retried soon enough to recover, and a long interval does not turn one
                    // failure into a ten-minute outage. The pause never undercuts the time the
                    // failed call already cost, so a bundle that hangs for its whole limit does
                    // not block the serial child again right away.
                    let call_cost = state
                        .last_attempt
                        .map(|at| at.elapsed().as_secs_f64())
                        .unwrap_or(0.0);
                    let delay = (MIN_RETRY_DELAY * 2f64.powi(state.failures.min(6) as i32 - 1))
                        .clamp(MIN_RETRY_DELAY, MAX_RETRY_DELAY)
                        .max(call_cost);
                    state.retry_at = Some(Instant::now() + Duration::from_secs_f64(delay));
                    let now = Instant::now();
                    // One line, with credentials removed: a git traceback can carry a token.
                    let message = password_free(&last_line(&message));
                    let log = state.last_error.as_deref() != Some(message.as_str())
                        || state
                            .last_error_log
                            .is_none_or(|at| now.duration_since(at).as_secs_f64() >= 60.0);
                    if log {
                        println!(
                            "airflow-dagproc: bundle {} refresh failed (attempt {}), retrying in {:.0}s: {}",
                            finished.bundle, state.failures, delay, message
                        );
                        state.last_error = Some(message);
                        state.last_error_log = Some(now);
                    }
                }
            }
        }
        changed
    }

    pub fn shutdown(&mut self) {
        if let Some(runner) = self.runner.take() {
            runner.abort();
        }
    }
}

/// The last non-empty line: the exception of a traceback, without its stack.
fn last_line(message: &str) -> String {
    message
        .lines()
        .map(str::trim)
        .rfind(|line| !line.is_empty())
        .unwrap_or_default()
        .to_string()
}

/// The serial child loop: one bundle call at a time, a fresh child after any killed call.
async fn run_child(
    command: Vec<String>,
    mut requests: mpsc::UnboundedReceiver<Request>,
    finished: mpsc::UnboundedSender<Finished>,
    idle_timeout: Duration,
) {
    let mut child: Option<Worker> = None;
    loop {
        let request = match child {
            Some(_) => match tokio::time::timeout(idle_timeout, requests.recv()).await {
                Ok(Some(request)) => request,
                Ok(None) => break,
                Err(_) => {
                    // No refresh is due soon: an idle interpreter is memory nobody needs.
                    if let Some(worker) = child.take() {
                        kill_worker(worker).await;
                    }
                    continue;
                }
            },
            None => match requests.recv().await {
                Some(request) => request,
                None => break,
            },
        };
        let mut killed = false;
        let outcome = match child.as_mut() {
            Some(worker) => call(worker, &request).await,
            None => match spawn_worker_grouped(&command, Duration::from_secs(60)).await {
                Ok(worker) => {
                    child = Some(worker);
                    call(child.as_mut().expect("spawned worker"), &request).await
                }
                Err(err) => Err(Failure::Child(err.to_string())),
            },
        };
        let outcome = match outcome {
            Ok(reply) => Ok(reply),
            Err(Failure::Provider(message)) => Err(message),
            Err(Failure::Child(message)) => {
                killed = true;
                Err(message)
            }
        };
        if killed && let Some(worker) = child.take() {
            kill_worker(worker).await;
        }
        let _ = finished.send(Finished {
            bundle: request.bundle,
            outcome,
            killed,
        });
    }
    if let Some(worker) = child.take() {
        kill_worker(worker).await;
    }
}

enum Failure {
    /// The bundle class failed (a down git server, bad credentials): the child is still sane.
    Provider(String),
    /// The child could not answer: it is killed and restarted on the next request.
    Child(String),
}

async fn call(worker: &mut Worker, request: &Request) -> Result<Refresh, Failure> {
    let payload = json!({
        "mode": "bundle-refresh",
        "id": request.id,
        "bundle_name": request.bundle,
        "recover": request.recover,
    });
    worker.send(&payload).await.map_err(Failure::Child)?;
    let reply = match tokio::time::timeout(request.timeout, worker.receive_reply()).await {
        Ok(Ok(reply)) => reply,
        Ok(Err(message)) => return Err(Failure::Child(message)),
        Err(_) => {
            return Err(Failure::Child(format!(
                "bundle child killed after {:.1}s",
                request.timeout.as_secs_f64()
            )));
        }
    };
    if reply.get("id").and_then(Value::as_u64) != Some(request.id) {
        return Err(Failure::Child(format!(
            "bundle child answered id {:?} for request {}",
            reply.get("id"),
            request.id
        )));
    }
    if reply.get("ok").and_then(Value::as_bool) != Some(true) {
        let message = reply
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("bundle child failed")
            .to_string();
        return Err(Failure::Provider(message));
    }
    let result = reply.get("result").cloned().unwrap_or(Value::Null);
    serde_json::from_value(result)
        .map_err(|err| Failure::Child(format!("bundle child protocol: {err}")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;

    fn spec(name: &str, local: bool) -> BundleSpec {
        BundleSpec {
            name: name.to_string(),
            classpath: if local {
                "airflow.dag_processing.bundles.local.LocalDagBundle".to_string()
            } else {
                "airflow.providers.git.bundles.git.GitDagBundle".to_string()
            },
            kwargs: Value::Object(Default::default()),
            path: format!("/tmp/{name}"),
            custom_importers: false,
            refresh_interval: Some(300.0),
            supports_versioning: !local,
        }
    }

    fn fake_child(dir: &std::path::Path, body: &str) -> Vec<String> {
        let path = dir.join("child.sh");
        fs::write(&path, body).expect("script");
        // Read by sh, never exec'd: a test forking meanwhile holds the write fd (ETXTBSY).
        vec!["/bin/sh".into(), path.to_string_lossy().into_owned()]
    }

    fn temp_dir(name: &str) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("airflow-bundles-{name}-{}", std::process::id()));
        let _ = fs::remove_dir_all(&path);
        fs::create_dir_all(&path).expect("temp dir");
        path
    }

    fn refreshes(child: Vec<String>) -> BundleRefreshes {
        let mut refreshes = BundleRefreshes::new(
            child,
            Duration::from_secs(3),
            Duration::from_secs(3),
            300.0,
            0.0,
        );
        refreshes.idle_timeout = Duration::from_millis(300);
        refreshes
    }

    async fn wait_collected(refreshes: &mut BundleRefreshes, timeout: Duration) -> Vec<String> {
        let started = Instant::now();
        loop {
            let changed = refreshes.collect();
            if !changed.is_empty() || started.elapsed() > timeout {
                return changed;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    #[tokio::test]
    async fn only_a_versioned_bundle_starts_the_cleanup_once_per_interval() {
        let dir = temp_dir("cleanup");
        let marker = dir.join("runs");
        let child = fake_child(&dir, &format!("echo \"$1\" >> {}\n", marker.display()));
        let mut refreshes = refreshes(child);
        refreshes.cleanup_interval = Some(Duration::from_secs(300));
        refreshes.clean_stale_versions(&[spec("local", true)]);
        assert!(refreshes.cleanup.is_none());
        refreshes.clean_stale_versions(&[spec("git", false)]);
        refreshes
            .cleanup
            .take()
            .expect("started")
            .await
            .expect("run");
        refreshes.clean_stale_versions(&[spec("git", false)]);
        assert!(refreshes.cleanup.is_none(), "not due yet");
        assert_eq!(fs::read_to_string(&marker).unwrap(), "--cleanup-bundles\n");
    }

    #[test]
    fn only_a_versioned_bundle_has_a_version_to_record() {
        let mut refreshes = refreshes(Vec::new());
        for (name, supports_versioning) in [("git", true), ("s3", false)] {
            refreshes.states.insert(
                name.to_string(),
                BundleState {
                    version: Some("abc".to_string()),
                    supports_versioning,
                    ..Default::default()
                },
            );
        }
        assert_eq!(refreshes.version("git").0.as_deref(), Some("abc"));
        assert_eq!(refreshes.version("s3"), (None, None));
        assert_eq!(refreshes.version("dags-folder"), (None, None));
    }

    #[tokio::test]
    async fn a_local_bundle_never_starts_a_child() {
        let dir = temp_dir("local");
        let marker = dir.join("spawned");
        let child = fake_child(
            &dir,
            &format!(
                "echo spawn >> {}\nprintf '{{\"ok\":true,\"ready\":true}}\n'\nwhile read line; do :; done\n",
                marker.display()
            ),
        );
        let mut refreshes = refreshes(child);
        refreshes.tick(&[spec("local", true)]);
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(refreshes.collect().is_empty());
        assert!(!marker.exists(), "no child for a local-only config");
        assert_eq!(
            refreshes.path_for(&spec("local", true)).as_deref(),
            Some("/tmp/local")
        );
    }

    #[tokio::test]
    async fn a_successful_refresh_reports_the_path_and_version() {
        let dir = temp_dir("ok");
        let child = fake_child(
            &dir,
            r#"printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  printf '{"ok":true,"id":%s,"result":{"path":"/tmp/git","version":"v1","supports_versioning":true,"refresh_interval":300}}\n' "$id"
done
"#,
        );
        let mut refreshes = refreshes(child);
        refreshes.tick(&[spec("git", false)]);
        let changed = wait_collected(&mut refreshes, Duration::from_secs(10)).await;
        assert_eq!(changed, ["git"]);
        assert_eq!(
            refreshes.path_for(&spec("git", false)).as_deref(),
            Some("/tmp/git")
        );
    }

    #[tokio::test]
    async fn a_hanging_bundle_is_killed_and_the_next_one_runs() {
        let dir = temp_dir("hang");
        let child = fake_child(
            &dir,
            r#"printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  case "$line" in
    *'"bundle_name":"hang"'*) sleep 30 ;;
    *) printf '{"ok":true,"id":%s,"result":{"path":"/tmp/fast","version":"v2","refresh_interval":300}}\n' "$id" ;;
  esac
done
"#,
        );
        let mut refreshes = refreshes(child);
        let started = Instant::now();
        refreshes.tick(&[spec("hang", false), spec("fast", false)]);
        let changed = wait_collected(&mut refreshes, Duration::from_secs(10)).await;
        assert_eq!(changed, ["fast"]);
        assert!(started.elapsed() < Duration::from_secs(8));
        let state = refreshes.states.get("hang").expect("state");
        assert!(state.retry_at.is_some(), "the failed bundle backs off");
        assert!(state.recover, "the next call must recover");
    }

    #[tokio::test]
    async fn a_bundle_that_failed_lately_is_refreshed_after_the_healthy_ones() {
        let dir = temp_dir("order");
        let marker = dir.join("order");
        let child = fake_child(
            &dir,
            &format!(
                r#"printf '{{"ok":true,"ready":true}}\n'
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  name=$(printf '%s' "$line" | sed -n 's/.*"bundle_name":"\([^"]*\)".*/\1/p')
  echo "$name" >> {}
  case "$line" in
    *'"bundle_name":"bad"'*) printf '{{"ok":false,"error":"git down","id":%s}}\n' "$id" ;;
    *) printf '{{"ok":true,"id":%s,"result":{{"path":"/tmp/%s","refresh_interval":1}}}}\n' "$id" "$name" ;;
  esac
done
"#,
                marker.display()
            ),
        );
        let mut refreshes = refreshes(child);
        let mut bad = spec("bad", false);
        bad.refresh_interval = Some(0.05);
        let mut good = spec("good", false);
        good.refresh_interval = Some(0.05);
        refreshes.tick(&[bad.clone(), good.clone()]);
        let started = Instant::now();
        let settled = |refreshes: &BundleRefreshes| {
            refreshes.states.get("bad").is_some_and(|s| s.failures > 0)
                && refreshes
                    .states
                    .get("good")
                    .is_some_and(|s| s.local_root.is_some())
        };
        while !settled(&refreshes) && started.elapsed() < Duration::from_secs(10) {
            refreshes.collect();
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        for name in ["bad", "good"] {
            let state = refreshes.states.get_mut(name).expect("state");
            state.last_attempt = Some(Instant::now() - Duration::from_secs(10));
        }
        refreshes.states.get_mut("bad").expect("bad").retry_at =
            Some(Instant::now() - Duration::from_secs(1));
        fs::write(&marker, "").expect("marker");
        refreshes.tick(&[bad, good]);
        tokio::time::sleep(Duration::from_millis(300)).await;
        let order = fs::read_to_string(&marker).unwrap_or_default();
        let order: Vec<&str> = order.lines().collect();
        assert!(order.len() >= 2, "{order:?}");
        assert_eq!(
            &order[order.len() - 2..],
            ["good", "bad"],
            "the healthy bundle goes first: {order:?}"
        );
    }

    #[tokio::test]
    async fn a_bundle_error_keeps_the_child_and_only_the_first_call_recovers() {
        let dir = temp_dir("provider");
        let marker = dir.join("spawns");
        let child = fake_child(
            &dir,
            &format!(
                r#"echo spawn >> {}
printf '{{"ok":true,"ready":true}}\n'
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  case "$line" in *'"recover":true'*) echo recover >> {0} ;; *) echo plain >> {0} ;; esac
  printf '{{"ok":false,"error":"git down","id":%s}}\n' "$id"
done
"#,
                marker.display()
            ),
        );
        let mut refreshes = refreshes(child);
        let mut git = spec("git", false);
        git.refresh_interval = Some(0.05);
        for attempt in 1..=2 {
            refreshes.tick(std::slice::from_ref(&git));
            let started = Instant::now();
            while refreshes.states["git"].failures < attempt
                && started.elapsed() < Duration::from_secs(10)
            {
                refreshes.collect();
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
            let state = refreshes.states.get_mut("git").expect("state");
            state.retry_at = None;
            state.last_attempt = Some(Instant::now() - Duration::from_secs(10));
        }
        let state = &refreshes.states["git"];
        assert_eq!(state.last_error.as_deref(), Some("git down"));
        let calls = fs::read_to_string(&marker).unwrap_or_default();
        // One "spawn": the child is still sane after a bundle error.
        assert_eq!(
            calls.lines().collect::<Vec<_>>(),
            ["spawn", "recover", "plain"]
        );
    }

    #[tokio::test]
    async fn a_file_that_vanishes_during_a_refresh_is_not_ready() {
        let dir = temp_dir("vanish");
        let file = dir.join("dag.py");
        fs::write(&file, "from airflow import DAG\n").expect("file");
        let child = fake_child(
            &dir,
            &format!(
                r#"printf '{{"ok":true,"ready":true}}\n'
while IFS= read -r line; do
  id=$(printf '%s' "$line" | sed -n 's/.*"id":\([0-9]*\).*/\1/p')
  rm -f {file}
  sleep 1
  printf 'from airflow import DAG\n' > {file}
  printf '{{"ok":true,"id":%s,"result":{{"path":"{path}","version":"v1","supports_versioning":true,"refresh_interval":1}}}}\n' "$id"
done
"#,
                file = file.display(),
                path = dir.display()
            ),
        );
        let mut refreshes = refreshes(child);
        let mut racy = spec("racy", false);
        racy.refresh_interval = Some(0.05);
        refreshes.tick(&[racy]);
        let started = Instant::now();
        while file.exists() && started.elapsed() < Duration::from_secs(3) {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(!file.exists());
        assert!(refreshes.in_flight("racy"));
        assert!(
            !refreshes.file_ready("racy", &file),
            "a file removed by the refresh is not parsed"
        );
        let _ = wait_collected(&mut refreshes, Duration::from_secs(10)).await;
        assert!(file.exists());
        assert!(refreshes.file_ready("racy", &file));
    }

    fn alive(pid: i32) -> bool {
        std::process::Command::new("kill")
            .arg("-0")
            .arg(pid.to_string())
            .stderr(std::process::Stdio::null())
            .status()
            .map(|status| status.success())
            .unwrap_or(false)
    }

    #[tokio::test]
    async fn a_killed_bundle_child_takes_its_git_grandchild_with_it() {
        let dir = temp_dir("group");
        let marker = dir.join("grandchild");
        let child = fake_child(
            &dir,
            &format!(
                "printf '{{\"ok\":true,\"ready\":true}}\\n'\nsleep 30 &\necho $! > {}\nwait\n",
                marker.display()
            ),
        );
        let mut refreshes = refreshes(child);
        let mut hang = spec("hang", false);
        hang.refresh_interval = Some(0.05);
        refreshes.tick(&[hang]);
        let started = Instant::now();
        // `>` creates the file before the pid is in it: wait for the whole line.
        let mut written = String::new();
        while !written.ends_with('\n') && started.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(20)).await;
            written = fs::read_to_string(&marker).unwrap_or_default();
        }
        let pid: i32 = written.trim().parse().expect("pid");
        assert!(alive(pid));
        let started = Instant::now();
        while refreshes
            .states
            .get("hang")
            .is_none_or(|state| state.retry_at.is_none())
            && started.elapsed() < Duration::from_secs(10)
        {
            refreshes.collect();
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        let started = Instant::now();
        while alive(pid) && started.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert!(!alive(pid), "the grandchild of the killed child is gone");
    }

    #[tokio::test]
    async fn a_wrong_answer_id_kills_the_child() {
        let dir = temp_dir("id");
        let child = fake_child(
            &dir,
            r#"printf '{"ok":true,"ready":true}\n'
while IFS= read -r line; do
  printf '{"ok":true,"id":999,"result":{"path":"/tmp/x","refresh_interval":300}}\n'
done
"#,
        );
        let mut refreshes = refreshes(child);
        refreshes.tick(&[spec("git", false)]);
        let started = Instant::now();
        while refreshes.collect().is_empty() && started.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        let state = refreshes.states.get("git").expect("state");
        assert!(state.recover);
        assert!(state.retry_at.is_some());
        assert!(state.local_root.is_none());
    }

    #[tokio::test]
    async fn the_child_is_stopped_after_the_idle_timeout() {
        let dir = temp_dir("idle");
        let marker = dir.join("spawns");
        let child = fake_child(
            &dir,
            &format!(
                "echo spawn >> {}\nprintf '{{\"ok\":true,\"ready\":true}}\\n'\nwhile IFS= read -r line; do\n  id=$(printf '%s' \"$line\" | sed -n 's/.*\"id\":\\([0-9]*\\).*/\\1/p')\n  printf '{{\"ok\":true,\"id\":%s,\"result\":{{\"path\":\"/tmp/g\",\"refresh_interval\":1}}}}\\n' \"$id\"\ndone\n",
                marker.display()
            ),
        );
        let mut refreshes = refreshes(child);
        let mut short = spec("git", false);
        short.refresh_interval = Some(0.05);
        refreshes.tick(&[short.clone()]);
        let _ = wait_collected(&mut refreshes, Duration::from_secs(10)).await;
        // Idle for longer than the timeout, then ask again: a second start proves the first
        // child was stopped instead of staying resident.
        tokio::time::sleep(Duration::from_millis(500)).await;
        refreshes.tick(&[short]);
        let started = Instant::now();
        let spawns = || {
            fs::read_to_string(&marker)
                .map(|text| text.lines().count())
                .unwrap_or(0)
        };
        while spawns() < 2 && started.elapsed() < Duration::from_secs(5) {
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        assert_eq!(
            spawns(),
            2,
            "the idle child was stopped and a new one started"
        );
    }
}
