//! One Python process per request, bounded in number and in time.

use std::io::{Error, ErrorKind};
use std::process::{Output, Stdio};
use std::time::Duration;

use serde_json::Value;
use tokio::io::AsyncWriteExt;
use tokio::sync::Semaphore;

/// shortcut: a fixed number of children at once; make it an option if requests queue for long.
static SLOTS: Semaphore = Semaphore::const_new(4);

/// Run `command`, send it `request` on stdin and collect its output. `limit` covers the wait for a
/// slot, the write and the run; the child is killed when it ends.
pub(crate) async fn output(
    command: &str,
    request: &Value,
    limit: Duration,
) -> Result<Output, Error> {
    tokio::time::timeout(limit, run(command, request))
        .await
        .map_err(|_| Error::new(ErrorKind::TimedOut, "timed out"))?
}

async fn run(command: &str, request: &Value) -> Result<Output, Error> {
    let _slot = SLOTS.acquire().await.map_err(Error::other)?;
    let mut child = tokio::process::Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let stdin = child.stdin.take();
    let payload = request.to_string();
    // Write while reading: a child that answers before it has read everything would block both.
    let write = async move {
        match stdin {
            Some(mut stdin) => stdin.write_all(payload.as_bytes()).await,
            None => Ok(()),
        }
    };
    let (written, output) = tokio::join!(write, child.wait_with_output());
    written?;
    output
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn a_child_that_never_reads_its_request_times_out() {
        // Larger than a pipe buffer, so the write itself blocks.
        let request = Value::String("x".repeat(1 << 20));
        let error = output("exec sleep 30", &request, Duration::from_millis(200))
            .await
            .unwrap_err();
        assert_eq!(error.kind(), ErrorKind::TimedOut);
        let echoed = output("exec cat", &request, Duration::from_secs(30))
            .await
            .unwrap();
        assert_eq!(echoed.stdout.len(), request.to_string().len());
    }
}
