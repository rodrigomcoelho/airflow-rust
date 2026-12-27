//! `airflow db`.

use std::process::exit;

pub(crate) async fn run(args: &[String]) -> Option<i32> {
    match args {
        [command] if command == "migrate" => {
            let dsn = airflow_db::configured_dsn();
            print!("{}", airflow_db::migrate_banner(&dsn));
            match airflow_db::migrate(&airflow_db::database_url()).await {
                Ok(_) => {
                    print!("{}", airflow_db::migrate_done_line());
                    Some(0)
                }
                Err(err) => {
                    eprintln!("airflow: database migration failed: {err}");
                    exit(1);
                }
            }
        }
        _ => None,
    }
}
