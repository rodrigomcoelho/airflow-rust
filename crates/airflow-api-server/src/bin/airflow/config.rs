//! `airflow config`.

pub(crate) fn run(args: &[String]) -> Option<i32> {
    match args {
        [command] if command == "list" => {
            print!("{}", airflow_config::list_output());
            eprintln!("{}", airflow_config::LIST_STDERR_HINT);
            Some(0)
        }
        [command, section, key] if command == "get-value" => {
            match airflow_config::get(section, key) {
                Some(value) => println!("{value}"),
                // The original logs the miss to stdout and still exits 0.
                None => print!("{}", airflow_config::missing_line(section, key)),
            }
            Some(0)
        }
        _ => None,
    }
}
