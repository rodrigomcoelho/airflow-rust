//! `airflow scheduler`.

pub(crate) fn run(rest: &[String]) -> Option<i32> {
    // The binary, not the library: the signal handlers and the start-up of the hook, broker TLS
    // and key prefix live in its `main`.
    crate::exec_native("AIRFLOW_SCHEDULER_BIN", "airflow-scheduler", |command| {
        command.args(rest);
    })
}
