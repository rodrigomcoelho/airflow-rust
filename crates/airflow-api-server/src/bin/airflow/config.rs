//! `airflow config`.

pub(crate) fn run(args: &[String]) -> Option<i32> {
    match args {
        [command] if command == "list" => {
            print!("{}", airflow_config::list_output());
            eprintln!("{}", airflow_config::LIST_STDERR_HINT);
            Some(0)
        }
        [command, section, key] if command == "get-value" => {
            match airflow_config::try_get(section, key) {
                Ok(Some(value)) => println!("{value}"),
                // The original logs the miss to stdout and still exits 0.
                Ok(None) => print!("{}", airflow_config::missing_line(section, key)),
                // The original ends with the parser's traceback and exit 1.
                Err(err) => {
                    eprintln!("airflow: {err}");
                    return Some(1);
                }
            }
            Some(0)
        }
        _ => None,
    }
}
