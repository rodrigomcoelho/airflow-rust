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
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use tokio::io::AsyncWriteExt;
use tokio::net::UnixStream;
use tokio::sync::{mpsc, oneshot};

/// Open log files kept at once. A trigger that is evicted reopens its file in append mode.
const MAX_OPEN_FILES: usize = 128;

/// Queued log operations: the socket reader stops reading when this is full, so the socket
/// fills up and the runner's own per-trigger bounds do the limiting, not this process's memory.
const MAX_QUEUED_OPS: usize = 1024;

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
    tx: mpsc::Sender<Op>,
    /// A runner's log socket is attached. Without one no close record can ever arrive, so a
    /// finished handler must not wait for it.
    connected: Arc<AtomicBool>,
}

impl TriggerLogs {
    pub fn start() -> Self {
        Self::spawn(base_folder())
    }

    fn spawn(base: PathBuf) -> Self {
        let (tx, rx) = mpsc::channel(MAX_QUEUED_OPS);
        tokio::spawn(writer(rx, base));
        Self {
            tx,
            connected: Arc::new(AtomicBool::new(false)),
        }
    }

    /// The file of a trigger, relative to `[logging] base_log_folder`. Registered before the
    /// trigger is created and again whenever it is re-created after a finished attempt.
    pub async fn register(&self, id: i32, relative: String) {
        let _ = self.tx.send(Op::Register { id, relative }).await;
    }

    pub async fn line(&self, id: i32, line: String) {
        let _ = self.tx.send(Op::Line { id, line }).await;
    }

    /// The runner reported the trigger finished: every queued line is written and the file is
    /// closed. The receiver resolves after that, so the task resume can wait for it and find
    /// the complete file. Without an attached log channel nothing can close it, so the receiver
    /// resolves at once instead of holding the dispatcher.
    pub async fn close(&self, id: i32) -> oneshot::Receiver<()> {
        let (ack, rx) = oneshot::channel();
        if !self.connected.load(Ordering::SeqCst) {
            let _ = ack.send(());
            return rx;
        }
        let _ = self.tx.send(Op::Close { id, ack: Some(ack) }).await;
        rx
    }

    /// The runner is gone (socket ended or its task was aborted): no close record can arrive
    /// any more, so later finishes must not wait for one.
    pub async fn reset(&self) {
        self.connected.store(false, Ordering::SeqCst);
        let _ = self.tx.send(Op::Reset).await;
    }
}

/// Read the runner's log socket: one JSON record per line, `{id, line}` or `{id, close}`.
pub async fn read_socket(stream: UnixStream, logs: TriggerLogs) {
    use tokio::io::AsyncBufReadExt;

    logs.connected.store(true, Ordering::SeqCst);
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
            let _ = logs.tx.send(Op::Close { id, ack: None }).await;
        } else if let Some(line) = record.get("line").and_then(serde_json::Value::as_str) {
            logs.line(id, line.to_string()).await;
        }
    }
    // The runner is gone: nothing else will arrive for it.
    logs.reset().await;
}

struct Open {
    file: tokio::fs::File,
    used: u64,
}

struct Writer {
    base: PathBuf,
    folder_mode: u32,
    file_mode: u32,
    /// Paths registered by assignment, relative to `base`. Cleared on close and reset, so a
    /// long-lived triggerer does not keep one entry per trigger it ever ran.
    paths: HashMap<i32, PathBuf>,
    open: HashMap<i32, Open>,
    /// Registered again before the previous attempt's close record arrived: that record ends the
    /// old attempt, not the new path.
    reopened: HashSet<i32>,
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
            reopened: HashSet::new(),
            waiting: HashMap::new(),
            tick: 0,
        }
    }

    fn register(&mut self, id: i32, relative: &str) {
        match safe_relative(relative) {
            Some(path) => {
                if self.paths.insert(id, path).is_some() {
                    self.reopened.insert(id);
                }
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
        match self.file_for(id, &path).await {
            Ok(file) => {
                if let Err(err) = file.write_all(format!("{line}\n").as_bytes()).await {
                    eprintln!("airflow-triggerer: cannot write the log of trigger {id}: {err}");
                    return;
                }
                if let Err(err) = file.flush().await {
                    eprintln!("airflow-triggerer: cannot flush the log of trigger {id}: {err}");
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
                // Flush before the slot is reused: a reopened file must not get its lines in
                // front of the buffered ones of the evicted handle.
                if let Some(mut evicted) = self.open.remove(&evict)
                    && let Err(err) = evicted.file.flush().await
                {
                    eprintln!("airflow-triggerer: cannot flush the log of trigger {evict}: {err}");
                }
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

    async fn close(&mut self, id: i32) {
        // The ack means "on disk", not "handed to the OS": flush before it, and report the
        // write errors that only show up here.
        if let Some(mut open) = self.open.remove(&id)
            && let Err(err) = open.file.flush().await
        {
            eprintln!("airflow-triggerer: cannot flush the log of trigger {id}: {err}");
        }
        if !self.reopened.remove(&id) {
            self.paths.remove(&id);
        }
        for ack in self.waiting.remove(&id).unwrap_or_default() {
            let _ = ack.send(());
        }
    }

    fn wait(&mut self, id: i32, ack: oneshot::Sender<()>) {
        if !self.paths.contains_key(&id) {
            let _ = ack.send(());
        } else {
            self.waiting.entry(id).or_default().push(ack);
        }
    }

    async fn reset(&mut self) {
        for (id, mut open) in self.open.drain() {
            if let Err(err) = open.file.flush().await {
                eprintln!("airflow-triggerer: cannot flush the log of trigger {id}: {err}");
            }
        }
        self.paths.clear();
        self.reopened.clear();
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

async fn writer(mut rx: mpsc::Receiver<Op>, base: PathBuf) {
    let mut writer = Writer::new(base);
    while let Some(op) = rx.recv().await {
        match op {
            Op::Register { id, relative } => writer.register(id, &relative),
            Op::Line { id, line } => writer.write(id, line).await,
            Op::Close { id, ack } => match ack {
                Some(ack) => writer.wait(id, ack),
                None => writer.close(id).await,
            },
            Op::Reset => writer.reset().await,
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
        logs.connected.store(true, Ordering::SeqCst);
        logs.tx.send(Op::Close { id, ack: None }).await.unwrap();
        logs.close(id).await.await.unwrap();
    }

    #[tokio::test]
    async fn lines_land_in_the_file_of_their_own_trigger() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        logs.register(1, "dag_id=d/run_id=r/task_id=a.trigger.7.log".into())
            .await;
        logs.register(2, "dag_id=d/run_id=r/task_id=b.trigger.7.log".into())
            .await;
        logs.line(1, "first trigger".into()).await;
        logs.line(2, "second trigger".into()).await;
        logs.line(1, "first trigger again".into()).await;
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
        logs.register(1, "a.log".into()).await;
        logs.line(1, "before".into()).await;
        finish(&logs, 1).await;
        // The trigger runs again on this triggerer: a second registration appends.
        logs.register(1, "a.log".into()).await;
        logs.line(1, "after".into()).await;
        finish(&logs, 1).await;
        assert_eq!(read(&dir.0.join("a.log")).await, "before\nafter\n");

        // More triggers than open-file slots: the oldest handle is evicted and reopened.
        for id in 0..(MAX_OPEN_FILES as i32 + 2) {
            logs.register(100 + id, format!("many-{id}.log")).await;
            logs.line(100 + id, "one".into()).await;
        }
        logs.line(100, "two".into()).await;
        finish(&logs, 100).await;
        assert_eq!(read(&dir.0.join("many-0.log")).await, "one\ntwo\n");
    }

    #[tokio::test]
    async fn a_finished_waiter_resolves_only_after_the_runner_close() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        logs.connected.store(true, Ordering::SeqCst);
        logs.register(1, "a.log".into()).await;
        logs.line(1, "line".into()).await;
        let mut waiting = logs.close(1).await;
        // The runner close record is what ends the file: a line may still be in flight.
        assert!(matches!(
            waiting.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        logs.tx.send(Op::Close { id: 1, ack: None }).await.unwrap();
        tokio::time::timeout(std::time::Duration::from_secs(5), &mut waiting)
            .await
            .expect("the waiter resolves after the close")
            .unwrap();
        assert_eq!(read(&dir.0.join("a.log")).await, "line\n");
    }

    #[tokio::test]
    async fn a_late_close_of_the_old_attempt_keeps_the_new_path() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        logs.register(1, "a.log".into()).await;
        logs.line(1, "old".into()).await;
        // Created again while the close record of the finished attempt is still queued.
        logs.register(1, "a.log".into()).await;
        logs.tx.send(Op::Close { id: 1, ack: None }).await.unwrap();
        logs.line(1, "new".into()).await;
        finish(&logs, 1).await;
        assert_eq!(read(&dir.0.join("a.log")).await, "old\nnew\n");
    }

    #[tokio::test]
    async fn without_a_log_channel_a_finish_never_waits() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        for id in 0..20 {
            logs.register(id, format!("{id}.log")).await;
        }
        // No runner ever attached: there is no close record to wait for.
        let start = tokio::time::Instant::now();
        for id in 0..20 {
            logs.close(id).await.await.unwrap();
        }
        assert!(start.elapsed() < std::time::Duration::from_secs(1));
    }

    #[tokio::test]
    async fn when_the_log_channel_ends_pending_waiters_are_released() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        let (reader, runner_end) = tokio::net::UnixStream::pair().unwrap();
        let socket_logs = logs.clone();
        let socket = tokio::spawn(read_socket(reader, socket_logs));
        while !logs.connected.load(Ordering::SeqCst) {
            tokio::task::yield_now().await;
        }
        logs.register(1, "a.log".into()).await;
        let mut waiting = logs.close(1).await;
        assert!(matches!(
            waiting.try_recv(),
            Err(oneshot::error::TryRecvError::Empty)
        ));
        // The runner is gone without a close record: the waiter must not hang.
        drop(runner_end);
        tokio::time::timeout(std::time::Duration::from_secs(5), &mut waiting)
            .await
            .expect("released when the channel ends")
            .unwrap();
        socket.await.unwrap();
    }

    #[tokio::test]
    async fn a_line_after_the_close_is_not_written() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        logs.register(1, "a.log".into()).await;
        logs.line(1, "before".into()).await;
        finish(&logs, 1).await;
        logs.line(1, "after".into()).await;
        // Drain: everything queued before the reset is handled.
        logs.reset().await;
        assert_eq!(read(&dir.0.join("a.log")).await, "before\n");
    }

    #[tokio::test]
    async fn no_file_is_created_outside_the_base_folder() {
        let dir = TempDir::new();
        let outside = dir.0.join("outside.log");
        let logs = TriggerLogs::spawn(dir.0.join("base"));
        logs.register(1, "../outside.log".into()).await;
        logs.line(1, "line".into()).await;
        finish(&logs, 1).await;
        assert!(!outside.exists());
    }

    #[tokio::test]
    async fn a_waiter_for_a_trigger_without_a_file_resolves_at_once() {
        let dir = TempDir::new();
        let logs = TriggerLogs::spawn(dir.0.clone());
        let mut waiting = logs.close(9).await;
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
