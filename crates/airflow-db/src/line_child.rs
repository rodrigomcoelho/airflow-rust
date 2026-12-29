//! A long-lived Python child that answers one JSON line per JSON request line.

use std::process::Stdio;
use std::time::Duration;

use serde_json::Value;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::process::{Child, ChildStdin, ChildStdout, Command};
use tokio::sync::Mutex;

const TIMEOUT: Duration = Duration::from_secs(120);

pub struct LineChild {
    // Held so that dropping the value kills the child.
    _child: Child,
    stdin: ChildStdin,
    stdout: BufReader<ChildStdout>,
}

/// Send `request` to the child in `slot`, starting `command` when there is none, and return its
/// answer line. A cancelled or failed exchange drops, and so kills, the child.
pub async fn call(
    slot: &Mutex<Option<LineChild>>,
    command: &str,
    request: &Value,
) -> std::io::Result<String> {
    let mut slot = slot.lock().await;
    let child = match slot.take() {
        Some(child) => child,
        None => spawn(command)?,
    };
    let (child, line) = tokio::time::timeout(TIMEOUT, exchange(child, request))
        .await
        .unwrap_or_else(|_| Err(std::io::ErrorKind::TimedOut.into()))?;
    *slot = Some(child);
    Ok(line)
}

fn spawn(command: &str) -> std::io::Result<LineChild> {
    let mut child = Command::new("sh")
        .arg("-c")
        .arg(command)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .kill_on_drop(true)
        .spawn()?;
    let (Some(stdin), Some(stdout)) = (child.stdin.take(), child.stdout.take()) else {
        return Err(std::io::ErrorKind::BrokenPipe.into());
    };
    Ok(LineChild {
        _child: child,
        stdin,
        stdout: BufReader::new(stdout),
    })
}

async fn exchange(mut child: LineChild, request: &Value) -> std::io::Result<(LineChild, String)> {
    child
        .stdin
        .write_all(format!("{request}\n").as_bytes())
        .await?;
    child.stdin.flush().await?;
    let mut line = String::new();
    if child.stdout.read_line(&mut line).await? == 0 {
        return Err(std::io::ErrorKind::UnexpectedEof.into());
    }
    Ok((child, line))
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[tokio::test]
    async fn a_child_answers_line_by_line_and_a_dead_one_is_an_error() {
        let slot = Mutex::new(None);
        let echo = "while read -r line; do echo \"$line\"; done";
        for n in 1..3 {
            let line = call(&slot, echo, &json!(n)).await.expect("answer");
            assert_eq!(line.trim(), n.to_string());
        }
        let slot = Mutex::new(None);
        assert!(call(&slot, "read -r _", &json!({})).await.is_err());
        assert!(slot.lock().await.is_none());
    }
}
