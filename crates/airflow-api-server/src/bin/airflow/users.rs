//! `airflow users`.

use std::process::exit;

pub(crate) async fn run(args: &[String]) -> Option<i32> {
    match args {
        [command, rest @ ..] if command == "create" => {
            if let Some((username, firstname, lastname, email, role, password)) =
                parse_users_create(rest)
            {
                match airflow_fab::create_user(
                    &username, &firstname, &lastname, &email, &role, &password,
                )
                .await
                {
                    Ok(airflow_fab::CreateUserOutcome::Created) => {
                        println!(r#"User "{username}" created with role "{role}""#);
                        return Some(0);
                    }
                    Ok(airflow_fab::CreateUserOutcome::Exists) => {
                        println!("{username} already exists in the db");
                        return Some(0);
                    }
                    // The reference prints the role list through `SystemExit`; let it answer.
                    Ok(airflow_fab::CreateUserOutcome::InvalidRole(_)) => {}
                    Err(err) => {
                        eprintln!("airflow: cannot create user: {err}");
                        exit(1);
                    }
                }
            }
            None
        }
        _ => None,
    }
}

/// `airflow users create` long/short options (`--flag value` or `--flag=value`). `None` means the
/// reference CLI should answer (prompt, random password or an unknown flag).
fn parse_users_create(args: &[String]) -> Option<(String, String, String, String, String, String)> {
    let mut username = None;
    let mut firstname = None;
    let mut lastname = None;
    let mut email = None;
    let mut role = None;
    let mut password = None;
    let mut index = 0;
    while index < args.len() {
        let (flag, inline) = match args[index].split_once('=') {
            Some((flag, value)) => (flag, Some(value.to_string())),
            None => (args[index].as_str(), None),
        };
        let slot = match flag {
            "--username" | "-u" => &mut username,
            "--firstname" | "-f" => &mut firstname,
            "--lastname" | "-l" => &mut lastname,
            "--email" | "-e" => &mut email,
            "--role" | "-r" => &mut role,
            "--password" | "-p" => &mut password,
            _ => return None,
        };
        let value = match inline {
            Some(value) => {
                index += 1;
                value
            }
            None => {
                let value = args.get(index + 1)?.clone();
                index += 2;
                value
            }
        };
        *slot = Some(value);
    }
    Some((username?, firstname?, lastname?, email?, role?, password?))
}
