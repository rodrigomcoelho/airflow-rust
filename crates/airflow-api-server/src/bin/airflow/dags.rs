//! `airflow dags`.

use std::process::exit;

pub(crate) async fn run(args: &[String]) -> Option<i32> {
    match args {
        [command] if command == "list" => match airflow_cli_dags::load_rows().await {
            Ok(rows) => {
                print!("{}", airflow_cli_dags::table(&rows));
                Some(0)
            }
            Err(err) => {
                eprintln!("airflow: cannot list Dags: {err}");
                exit(1);
            }
        },
        _ => None,
    }
}
