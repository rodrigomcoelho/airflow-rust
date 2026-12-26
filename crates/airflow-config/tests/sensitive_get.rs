//! `get` resolves the `_cmd` variants of sensitive options, as `conf.get` does in 3.4.1.
//! One test: the process environment and the parsed `airflow.cfg` are global.

#[test]
fn get_resolves_sensitive_variants_in_the_reference_order() {
    let dir = std::env::temp_dir().join(format!("airflow-config-get-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let cfg = dir.join("airflow.cfg");
    std::fs::write(
        &cfg,
        "[core]\nfernet_key = from-file\n[database]\nsql_alchemy_conn_cmd = echo from-file-cmd\n\
         [api_auth]\njwt_secret_cmd = echo jwt-from-file-cmd\n[smtp]\nsmtp_host_cmd = echo ignored\n\
         [webserver]\nsecret_key = old-name\n",
    )
    .unwrap();
    // SAFETY: this is the only test of the binary.
    unsafe {
        std::env::set_var("AIRFLOW_CONFIG", &cfg);
        std::env::set_var("AIRFLOW__CORE__FERNET_KEY_CMD", "echo from-env-cmd");
        for name in [
            "AIRFLOW__CORE__FERNET_KEY",
            "AIRFLOW__API_AUTH__JWT_SECRET",
            "AIRFLOW__API__SECRET_KEY",
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
        ] {
            std::env::remove_var(name);
        }
    }
    let get = |section, key| airflow_config::get(section, key).unwrap_or_default();
    assert_eq!(get("core", "fernet_key"), "from-env-cmd");
    assert_eq!(get("database", "sql_alchemy_conn"), "from-file-cmd");
    assert_eq!(get("api_auth", "jwt_secret"), "jwt-from-file-cmd");
    // The pre-3.0 name of an option still counts.
    assert_eq!(get("api", "secret_key"), "old-name");
    // `_cmd` is only read for sensitive options.
    assert_ne!(get("smtp", "smtp_host"), "ignored");

    // An environment value beats every `_cmd`, even when empty.
    // SAFETY: as above.
    unsafe { std::env::set_var("AIRFLOW__CORE__FERNET_KEY", "") };
    assert_eq!(get("core", "fernet_key"), "");
    std::fs::remove_dir_all(dir).unwrap();
}
