//! `airflow-execution`: the Execution API the Python worker calls while running a task.

#[tokio::main]
async fn main() {
    if let Err(err) = airflow_dags::ti_mutation::initialize().await {
        eprintln!("airflow-execution: task_instance_mutation_hook: {err}");
        std::process::exit(1);
    }
    let pool = match airflow_db::pool().await {
        Some(pool) => pool,
        None => {
            eprintln!("airflow-execution: database unavailable");
            std::process::exit(1);
        }
    };
    let app = airflow_execution::router(pool, airflow_execution::refresh_from_config());
    let app = airflow_execution::answer_500_on_panic(app);
    let port = std::env::var("EXECUTION_PORT").unwrap_or_else(|_| "18093".to_string());
    let listener = match tokio::net::TcpListener::bind(format!("0.0.0.0:{port}")).await {
        Ok(listener) => listener,
        Err(err) => {
            eprintln!("airflow-execution: cannot bind {port}: {err}");
            std::process::exit(1);
        }
    };
    println!("airflow-execution: listening on {port}");
    if let Err(err) = axum::serve(listener, app).await {
        eprintln!("airflow-execution: {err}");
    }
}
