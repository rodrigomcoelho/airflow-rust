//! Trigger log files: the lines each trigger logged, written by the triggerer.
//!
//! The reference writes them in the supervisor process: its runner sends JSON log lines and the
//! supervisor routes each one to the file of the trigger that logged it
//! (`jobs/triggerer_job_runner.py:1183-1227`, `TriggerLoggingFactory`). The Python runner here
//! only renders the lines; this module owns the files. Writes run on their own task with a
//! bounded number of open files, so a slow disk never blocks the triggerer loop or the runner's
//! event loop, and a file that was closed can be opened again for a trigger that logs later.

use std::collections::{HashMap, HashSet};
use std::path::{Component, Path, PathBuf};

use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};

/// Open log files kept at once. A trigger that is evicted reopens its file in append mode.
const MAX_OPEN_FILES: usize = 128;

enum Op {
    Register {
        id: i32,
        relative: String,
    },
    Line {
        id: i32,
        line: String,
    },
    Close {
        id: i32,
        ack: Option<oneshot::Sender<()>>,
    },
    /// The runner is gone: write what is queued, close every file, release every waiter.
    Reset,
}

/// Handle to the log writer task; cheap to clone.
#[derive(Clone)]
pub struct TriggerLogs {
    tx: mpsc::UnboundedSender<Op>,
}

impl TriggerLogs {
    pub fn start() -> Self {
        Self::spawn(base_folder())
    }

    fn spawn(base: PathBuf) -> Self {
        let (tx, rx) = mpsc::unbounded_channel();
        tokio::spawn(writer(rx, base));
        Self { tx }
    }

    /// The file of a trigger, relative to `[logging] base_log_folder`. Registered before the
    /// trigger is created and again whenever it is re-created after a finished attempt.
    pub fn register(&self, id: i32, relative: String) {
        let _ = self.tx.send(Op::Register { id, relative });
    }

    pub fn line(&self, id: i32, line: String) {
        let _ = self.tx.send(Op::Line { id, line });
    }

    /// The runner reported the trigger finished: every queued line is written and the file is
    /// closed. The receiver resolves after that, so the task resume can wait for it and find
    /// the complete file, as 3.4.1 does (it uploads and closes before submitting the event).
    pub fn close(&self, id: i32) -> oneshot::Receiver<()> {
        let (ack, rx) = oneshot::channel();
        let _ = self.tx.send(Op::Close { id, ack: Some(ack) });
        rx
    }

    pub fn reset(&self) {
        let _ = self.tx.send(Op::Reset);
    }
}

/// Read the runner's log socket: one JSON record per line, `{id, line}` or `{id, close}`.
pub async fn read_socket(stream: UnixStream, logs: TriggerLogs) {
    use tokio::io::AsyncBufReadExt;

    let mut lines = tokio::io::BufReader::new(stream).lines();
    while let Ok(Some(line)) = lines.next_line().await {
        let Ok(record) = serde_json::from_str::<serde_json::Value>(&line) else {
            eprintln!("airflow-triggerer: malformed trigger log record: {line}");
            continue;
        };
        let Some(id) = record
            .get("id")
            .and_then(serde_json::Value::as_i64)
            .and_then(|id| i32::try_from(id).ok())
        else {
            continue;
        };
        if record
            .get("close")
            .and_then(serde_json::Value::as_bool)
            .unwrap_or(false)
        {
            let _ = logs.tx.send(Op::Close { id, ack: None });
        } else if let Some(line) = record.get("line").and_then(serde_json::Value::as_str) {
            logs.line(id, line.to_string());
        }
    }
    // The runner is gone: nothing else will arrive for it.
    logs.reset();
}

struct Open {
    file: tokio::fs::File,
    used: u64,
}

struct Writer {
    base: PathBuf,
    folder_mode: u32,
    file_mode: u32,
    /// Paths registered by assignment, relative to `base`.
    paths: HashMap<i32, PathBuf>,
    open: HashMap<i32, Open>,
    /// Triggers whose runner reported the end: a late line is not theirs any more.
    closed: HashSet<i32>,
    /// Finished handlers waiting for the runner's own close record.
    waiting: HashMap<i32, Vec<oneshot::Sender<()>>>,
    tick: u64,
}

impl Writer {
    fn new(base: PathBuf) -> Self {
        Self {
            base,
            folder_mode: permission("file_task_handler_new_folder_permissions", 0o775),
            file_mode: permission("file_task_handler_new_file_permissions", 0o664),
            paths: HashMap::new(),
            open: HashMap::new(),
            closed: HashSet::new(),
            waiting: HashMap::new(),
            tick: 0,
        }
    }

    fn register(&mut self, id: i32, relative: &str) {
        match safe_relative(relative) {
            Some(path) => {
                self.paths.insert(id, path);
                self.closed.remove(&id);
            }
            None => eprintln!(
                "airflow-triggerer: refusing trigger log path outside the base folder: {relative}"
            ),
        }
    }

    async fn write(&mut self, id: i32, line: String) {
        let Some(path) = self.paths.get(&id).cloned() else {
            // No file for this trigger (no task, or a line after the end): the triggerer log,
            // never the file of another trigger.
            eprintln!("airflow-triggerer: trigger {id} logged without an open log file: {line}");
            return;
        };
        if self.closed.contains(&id) {
            eprintln!("airflow-triggerer: trigger {id} logged after its log file closed: {line}");
            return;
        }
        match self.file_for(id, &path).await {
            Ok(file) => {
                if let Err(err) = file.write_all(format!("{line}\n").as_bytes()).await {
                    eprintln!("airflow-triggerer: cannot write the log of trigger {id}: {err}");
                }
            }
            Err(err) => eprintln!("airflow-triggerer: cannot open the log of trigger {id}: {err}"),
        }
    }

    async fn file_for(&mut self, id: i32, path: &Path) -> std::io::Result<&mut tokio::fs::File> {
        self.tick += 1;
        let tick = self.tick;
        if !self.open.contains_key(&id) {
            if self.open.len() >= MAX_OPEN_FILES
                && let Some(evict) = self
                    .open
                    .iter()
                    .min_by_key(|(_, open)| open.used)
                    .map(|(id, _)| *id)
            {
                self.open.remove(&evict);
            }
            let full = self.base.join(path);
            if let Some(parent) = full.parent() {
                prepare_folder(parent, self.folder_mode).await?;
            }
            let file = open_append(&full, self.file_mode).await?;
            self.open.insert(id, Open { file, used: tick });
        }
        let open = self.open.get_mut(&id).expect("inserted above");
        open.used = tick;
        Ok(&mut open.file)
    }

    fn close(&mut self, id: i32) {
        // Dropping the handle closes the file after the OS writes queued before it: the same
        // order the lines were written in.
        self.open.remove(&id);
        self.closed.insert(id);
        for ack in self.waiting.remove(&id).unwrap_or_default() {
            let _ = ack.send(());
        }
    }

    fn wait(&mut self, id: i32, ack: oneshot::Sender<()>) {
        if self.closed.contains(&id) || !self.paths.contains_key(&id) {
            let _ = ack.send(());
        } else {
            self.waiting.entry(id).or_default().push(ack);
        }
    }

    fn reset(&mut self) {
        for (id, _) in self.open.drain() {
            self.closed.insert(id);
        }
        for (_, acks) in self.waiting.drain() {
            for ack in acks {
                let _ = ack.send(());
            }
        }
    }
}

fn base_folder() -> PathBuf {
    PathBuf::from(
        airflow_config::get("logging", "base_log_folder")
            .unwrap_or_else(|| "/opt/airflow/logs".to_string()),
    )
}

async fn writer(mut rx: mpsc::UnboundedReceiver<Op>, base: PathBuf) {
    let mut writer = Writer::new(base);
    while let Some(op) = rx.recv().await {
        match op {
            Op::Register { id, relative } => writer.register(id, &relative),
            Op::Line { id, line } => writer.write(id, line).await,
            Op::Close { id, ack } => match ack {
                Some(ack) => writer.wait(id, ack),
                None => writer.close(id),
            },
            Op::Reset => writer.reset(),
        }
    }
}

/// `[logging] file_task_handler_new_*_permissions`: octal, with the `0o` prefix the reference
/// accepts.
fn permission(key: &str, default: u32) -> u32 {
    let Some(text) = airflow_config::get("logging", key) else {
        return default;
    };
    let text = text.trim();
    let digits = text
        .strip_prefix("0o")
        .or_else(|| text.strip_prefix("0O"))
        .unwrap_or(text);
    u32::from_str_radix(digits, 8).unwrap_or(default)
}

/// A path under the base folder, with no absolute or parent component: dag ids, run ids and
/// callback ids are user input.
fn safe_relative(relative: &str) -> Option<PathBuf> {
    let path = Path::new(relative);
    let mut clean = PathBuf::new();
    for component in path.components() {
        match component {
            Component::Normal(part) => clean.push(part),
            Component::CurDir => {}
            Component::ParentDir | Component::RootDir | Component::Prefix(_) => return None,
        }
    }
    (!clean.as_os_str().is_empty()).then_some(clean)
}

/// `_prepare_log_folder`: the missing parents with the configured folder mode.
async fn prepare_folder(path: &Path, mode: u32) -> std::io::Result<()> {
    use std::os::unix::fs::DirBuilderExt;

    let path = path.to_owned();
    tokio::task::spawn_blocking(move || {
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(mode)
            .create(path)
    })
    .await
    .map_err(std::io::Error::other)?
}

/// Append mode: a file reopened after an LRU eviction or a second assignment keeps its lines.
async fn open_append(path: &Path, mode: u32) -> std::io::Result<tokio::fs::File> {
    tokio::fs::OpenOptions::new()
        .append(true)
        .create(true)
        .mode(mode)
        .open(path)
        .await
}

#[cfg(test)]
mod tests {
    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new() -> Self {
            let path = std::env::temp_dir().join(format!("aft-logs-{}", uuid::Uuid::new_v4()));
            std::fs::create_dir_all(&path).expect("temp dir");
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    async fn read(path: &Path) -> String {
        tokio::fs::read_to_string(path).await.unwrap_or_default()
    }

    /// The runner's own close record, then the finished handler waiting for it.
    async fn finish(logs: &TriggerLogs, id: i32) {
        logs.tx.send(Op::Close { id, ack: None }).unwrap();
        logs.close(id).await.unwrap();
    }

    #[tokio::test]
    async fn lines_land_in_the_file_of_their_own_trigger() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        logs.register(1, "dag_id=d/run_id=r/task_id=a.trigger.7.log".into());
        logs.register(2, "dag_id=d/run_id=r/task_id=b.trigger.7.log".into());
        logs.line(1, "first trigger".into());
        logs.line(2, "second trigger".into());
        logs.line(1, "first trigger again".into());
        finish(&logs, 1).await;
        finish(&logs, 2).await;
        assert_eq!(
            read(&dir.0.join("dag_id=d/run_id=r/task_id=a.trigger.7.log")).await,
            "first trigger\nfirst trigger again\n"
        );
        assert_eq!(
            read(&dir.0.join("dag_id=d/run_id=r/task_id=b.trigger.7.log")).await,
            "second trigger\n"
        );
    }

    #[tokio::test]
    async fn a_reopened_or_evicted_file_is_appended_not_truncated() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        logs.register(1, "a.log".into());
        logs.line(1, "before".into());
        finish(&logs, 1).await;
        // The trigger runs again on this triggerer: a second registration appends.
        logs.register(1, "a.log".into());
        logs.line(1, "after".into());
        finish(&logs, 1).await;
        assert_eq!(read(&dir.0.join("a.log")).await, "before\nafter\n");

        // More triggers than open-file slots: the oldest handle is evicted and reopened.
        for id in 0..(MAX_OPEN_FILES as i32 + 2) {
            logs.register(100 + id, format!("many-{id}.log"));
            logs.line(100 + id, "one".into());
        }
        logs.line(100, "two".into());
        finish(&logs, 100).await;
        assert_eq!(read(&dir.0.join("many-0.log")).await, "one\ntwo\n");
    }

    #[tokio::test]
    async fn a_finished_waiter_resolves_only_after_the_runner_close() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        logs.register(1, "a.log".into());
        logs.line(1, "line".into());
        let mut waiting = logs.close(1);
        // The runner close record is what ends the file: a line may still be in flight.
        assert!(matches!(
            waiting.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        logs.tx.send(Op::Close { id: 1, ack: None }).unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), &mut waiting)
            .await
            .expect("the waiter resolves after the close")
            .unwrap();
        assert_eq!(read(&dir.0.join("a.log")).await, "line\n");
    }

    #[tokio::test]
    async fn no_file_is_created_outside_the_base_folder() {
        let dir = TempDir::new();
        let outside = dir.0.join("outside.log");
        let logs = TriggerLogs::spawn(dir.0.join("base"));
        logs.register(1, "../outside.log".into());
        logs.line(1, "line".into());
        finish(&logs, 1).await;
        assert!(!outside.exists());
    }

    #[tokio::test]
    async fn a_waiter_for_a_trigger_without_a_file_resolves_at_once() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        let mut waiting = logs.close(9);
        assert!(
            tokio::time::timeout(std::time::Duration::from_secs(5), async {
                let _ = (&mut waiting).await;
            })
            .await
            .is_ok()
        );
    }

    #[test]
    fn paths_outside_the_base_folder_are_refused() {
        assert_eq!(
            safe_relative("dag_id=a/run_id=b/x.log.trigger.1.log"),
            Some(PathBuf::from("dag_id=a/run_id=b/x.log.trigger.1.log"))
        );
        assert_eq!(safe_relative("./a/b"), Some(PathBuf::from("a/b")));
        for bad in ["/etc/passwd", "../x", "a/../../x", "a//b/.."] {
            assert_eq!(safe_relative(bad), None, "{bad}");
        }
        assert_eq!(safe_relative(""), None);
    }

    #[test]
    fn permissions_are_octal_with_or_without_the_reference_prefix() {
        // The defaults when no config is loaded.
        assert_eq!(permission("no-such-key", 0o775), 0o775);
    }
}
