//! A stop signal is sent to the process the container or service manager started, so a command
//! that hands over to another daemon must become it rather than wait for it.

use std::io::{BufRead, BufReader};
use std::os::unix::fs::PermissionsExt;
use std::process::{Command, Stdio};

#[test]
fn handed_over_commands_keep_the_process() {
    let dir = std::env::temp_dir().join(format!("airflow-shim-exec-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    // `docker` stands for the original CLI, which this checkout reaches through it.
    let daemon = dir.join("docker");
    std::fs::write(&daemon, "#!/bin/sh\necho $$\n").unwrap();
    std::fs::set_permissions(&daemon, std::fs::Permissions::from_mode(0o755)).unwrap();
    let path = format!("{}:{}", dir.display(), std::env::var("PATH").unwrap());

    for args in [
        &["celery", "worker"][..],
        &["scheduler"],
        &["dag-processor"],
        &["api-server"],
    ] {
        let mut child = Command::new(env!("CARGO_BIN_EXE_airflow"))
            .args(args)
            .env("AIRFLOW_HOME", &dir)
            .env("AIRFLOW_CONFIG", dir.join("airflow.cfg"))
            .env("AIRFLOW_WORKER_BIN", &daemon)
            .env("AIRFLOW_SCHEDULER_BIN", &daemon)
            .env("AIRFLOW_DAGPROC_BIN", &daemon)
            .env("PATH", &path)
            .stdout(Stdio::piped())
            .spawn()
            .unwrap();
        let mut line = String::new();
        BufReader::new(child.stdout.take().unwrap())
            .read_line(&mut line)
            .unwrap();
        child.wait().unwrap();
        assert_eq!(line.trim(), child.id().to_string(), "{args:?}");
    }
    std::fs::remove_dir_all(&dir).unwrap();
}
