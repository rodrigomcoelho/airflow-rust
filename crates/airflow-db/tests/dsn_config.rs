//! The metadata DSN follows the configuration like `conf.get("database", "sql_alchemy_conn")`.
//! One test: the process environment and the parsed `airflow.cfg` are global.

#[test]
fn database_url_reads_airflow_cfg_and_its_command_variant() {
    let dir = std::env::temp_dir().join(format!("airflow-db-dsn-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = dir.join("airflow.cfg");
    std::fs::write(
        &cfg,
        "[database]\nsql_alchemy_conn_cmd = echo postgresql+psycopg://u@db.example/meta\n",
    )
    .unwrap();
    // SAFETY: this is the only test of the binary.
    unsafe {
        std::env::set_var("AIRFLOW_CONFIG", &cfg);
        std::env::remove_var("AIRFLOW__DATABASE__SQL_ALCHEMY_CONN");
    }
    assert_eq!(airflow_db::database_url(), "postgres://u@db.example/meta");
    assert_eq!(
        airflow_db::configured_dsn(),
        "postgresql+psycopg://u@db.example/meta"
    );
    std::fs::remove_dir_all(dir).unwrap();
}
