//! `airflow dag-processor`.

pub(crate) fn run(rest: &[String]) -> Option<i32> {
    crate::exec_native("AIRFLOW_DAGPROC_BIN", "airflow-dagproc", |command| {
        command.args(rest);
    })
}
