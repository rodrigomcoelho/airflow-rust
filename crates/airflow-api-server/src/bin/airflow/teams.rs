//! `airflow teams` (`cli/commands/team_command.py`, 3.4.1).
//!
//! Left to the original CLI: any option not listed in [`parse`] (`--output` other than `table`,
//! `--verbose`), a bundle list `sync`/`verify` cannot read, and table cells Rich would rewrite.

use std::collections::{BTreeSet, HashSet};
use std::io::Write;

use serde_json::Value;
use sqlx::{PgConnection, PgPool};

const NAME_PATTERN: &str = "(?!.*__)[a-z0-9_-]{3,50}";

#[derive(Debug, PartialEq)]
enum Command {
    Create(String),
    Delete { name: String, yes: bool },
    List,
    Sync { dry_run: bool },
    Verify,
    Inspect(String),
}

impl Command {
    /// The reference function name, which the audit log records.
    fn event(&self) -> &'static str {
        match self {
            Command::Create(_) => "cli_team_create",
            Command::Delete { .. } => "cli_team_delete",
            Command::List => "cli_team_list",
            Command::Sync { .. } => "cli_team_sync",
            Command::Verify => "cli_team_verify",
            Command::Inspect(_) => "cli_team_inspect",
        }
    }

    fn team(&self) -> Option<&str> {
        match self {
            Command::Create(name) | Command::Delete { name, .. } | Command::Inspect(name) => {
                Some(name)
            }
            _ => None,
        }
    }
}

fn parse(args: &[String]) -> Option<Command> {
    let (command, rest) = args.split_first()?;
    let (mut names, mut yes, mut dry_run) = (Vec::new(), false, false);
    let mut rest = rest.iter();
    while let Some(arg) = rest.next() {
        match (command.as_str(), arg.as_str()) {
            ("delete", "-y" | "--yes") => yes = true,
            ("sync", "--dry-run") => dry_run = true,
            ("list" | "inspect", "-o" | "--output") if rest.next()? == "table" => {}
            ("list" | "inspect", "--output=table") => {}
            (_, value) if !value.starts_with('-') => names.push(value.to_string()),
            _ => return None,
        }
    }
    let mut names = names.into_iter();
    let parsed = match command.as_str() {
        "create" => Command::Create(names.next()?),
        "delete" => Command::Delete {
            name: names.next()?,
            yes,
        },
        "inspect" => Command::Inspect(names.next()?),
        "list" => Command::List,
        "sync" => Command::Sync { dry_run },
        "verify" => Command::Verify,
        _ => return None,
    };
    names.next().is_none().then_some(parsed)
}

fn valid_name(name: &str) -> bool {
    (3..=50).contains(&name.len())
        && !name.contains("__")
        && name
            .bytes()
            .all(|byte| matches!(byte, b'a'..=b'z' | b'0'..=b'9' | b'_' | b'-'))
}

/// `(bundle name, team name)` of `[dag_processor] dag_bundle_config_list`. `None` when the
/// reference could answer with an error: it validates the list and imports every class.
fn bundle_teams(raw: &str) -> Option<Vec<(String, Option<String>)>> {
    const KNOWN: [&str; 2] = [
        "airflow.dag_processing.bundles.local.LocalDagBundle",
        "airflow.providers.git.bundles.git.GitDagBundle",
    ];
    if raw.trim().is_empty() {
        return Some(Vec::new());
    }
    let mut seen = HashSet::new();
    serde_json::from_str::<Vec<Value>>(raw)
        .ok()?
        .iter()
        .map(|item| {
            let name = item.get("name")?.as_str()?;
            if name == "example_dags" || !seen.insert(name) {
                return None;
            }
            if !KNOWN.contains(&item.get("classpath")?.as_str()?) {
                return None;
            }
            if !item.get("kwargs").is_none_or(Value::is_object) {
                return None;
            }
            let team = match item.get("team_name") {
                None | Some(Value::Null) => None,
                Some(team) => Some(team.as_str()?.to_string()),
            };
            Some((name.to_string(), team))
        })
        .collect()
}

/// Settings the commands need, read before anything is written so that a fallback is still free.
struct Settings {
    multi_team: bool,
    pool_slots: i32,
    bundles: Vec<(String, Option<String>)>,
}

fn settings(command: &Command) -> Option<Settings> {
    let multi_team = airflow_config::multi_team();
    let pool_slots = airflow_config::get("core", "default_pool_task_slot_count")?
        .trim()
        .parse()
        .ok()?;
    let bundles = if multi_team && matches!(command, Command::Sync { .. } | Command::Verify) {
        bundle_teams(
            &airflow_config::get("dag_processor", "dag_bundle_config_list").unwrap_or_default(),
        )?
    } else {
        Vec::new()
    };
    Some(Settings {
        multi_team,
        pool_slots,
        bundles,
    })
}

/// `getpass.getuser()`.
fn user() -> String {
    ["LOGNAME", "USER", "LNAME", "USERNAME"]
        .iter()
        .find_map(|name| std::env::var(name).ok().filter(|value| !value.is_empty()))
        .or_else(|| {
            let status = std::fs::read_to_string("/proc/self/status").ok()?;
            let uid = status.lines().find_map(|line| line.strip_prefix("Uid:"))?;
            let uid = uid.split_whitespace().next()?;
            let passwd = std::fs::read_to_string("/etc/passwd").ok()?;
            passwd.lines().find_map(|line| {
                let mut fields = line.split(':');
                let name = fields.next()?;
                (fields.nth(1)? == uid).then(|| name.to_string())
            })
        })
        .unwrap_or_default()
}

/// `str(list_of_str)`.
fn python_list(items: &[String]) -> String {
    let items: Vec<String> = items
        .iter()
        .map(|item| airflow_fab::manage::python_repr(item))
        .collect();
    format!("[{}]", items.join(", "))
}

/// `default_action_log`: one `log` row before the command runs; a failure only warns.
async fn action_log(pool: &PgPool, command: &Command) {
    let argv: Vec<String> = std::env::args().collect();
    let host = std::fs::read_to_string("/proc/sys/kernel/hostname").unwrap_or_default();
    let extra = format!(
        r#"{{"host_name": {}, "full_command": {}}}"#,
        Value::from(host.trim()),
        Value::from(python_list(&argv))
    );
    let result = sqlx::query(
        "insert into log (dttm, event, owner, extra, team_name) values (now(), $1, $2, $3, $4)",
    )
    .bind(command.event())
    .bind(user())
    .bind(extra)
    .bind(command.team())
    .execute(pool)
    .await;
    if let Err(err) = result {
        eprintln!("airflow: failed to log action: {err}");
    }
}

fn default_pool(team: &str) -> String {
    format!("default_pool_{team}")
}

/// `Pool.create_or_update_pool` for the default pool of a team.
async fn create_default_pool(
    conn: &mut PgConnection,
    team: &str,
    slots: i32,
) -> Result<(), sqlx::Error> {
    let pool = default_pool(team);
    let description = format!("Default pool for team '{team}'");
    let updated = sqlx::query(
        "update slot_pool set slots = $2, description = $3, include_deferred = false, \
         team_name = $4 where pool = $1",
    )
    .bind(&pool)
    .bind(slots)
    .bind(&description)
    .bind(team)
    .execute(&mut *conn)
    .await?;
    if updated.rows_affected() == 0 {
        sqlx::query(
            "insert into slot_pool (pool, slots, description, include_deferred, team_name) \
             values ($1, $2, $3, false, $4)",
        )
        .bind(&pool)
        .bind(slots)
        .bind(&description)
        .bind(team)
        .execute(&mut *conn)
        .await?;
    }
    Ok(())
}

async fn has_default_pool(pool: &PgPool, team: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("select exists(select 1 from slot_pool where pool = $1 and team_name = $2)")
        .bind(default_pool(team))
        .bind(team)
        .fetch_one(pool)
        .await
}

async fn exists(pool: &PgPool, team: &str) -> Result<bool, sqlx::Error> {
    sqlx::query_scalar("select exists(select 1 from team where name = $1)")
        .bind(team)
        .fetch_one(pool)
        .await
}

async fn team_names(pool: &PgPool, sql: &'static str) -> Result<Vec<String>, sqlx::Error> {
    sqlx::query_scalar(sql).fetch_all(pool).await
}

/// `Err` is the `SystemExit` message; an empty one only sets the exit status.
type Outcome = Result<(), String>;

fn db_error(err: sqlx::Error) -> String {
    format!("airflow: {err}")
}

/// The name of `delete` and `inspect`: any stored name, so no pattern.
fn stored_name(raw: &str) -> Result<&str, String> {
    let name = raw.trim();
    if name.is_empty() {
        return Err("Team name cannot be empty".to_string());
    }
    Ok(name)
}

async fn create(pool: &PgPool, raw: &str, settings: &Settings) -> Outcome {
    let name = stored_name(raw)?;
    if !valid_name(name) {
        return Err(format!(
            "Invalid team name: must match regex {NAME_PATTERN}"
        ));
    }
    if exists(pool, name).await.map_err(db_error)? {
        return Err(format!("Team with name '{name}' already exists"));
    }
    let write = async {
        let mut tx = pool.begin().await?;
        sqlx::query("insert into team (name) values ($1)")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        if settings.multi_team {
            create_default_pool(&mut tx, name, settings.pool_slots).await?;
        }
        tx.commit().await
    };
    write
        .await
        .map_err(|err: sqlx::Error| format!("Failed to create team '{name}': {err}"))?;
    println!("Team '{name}' created successfully.");
    Ok(())
}

async fn delete(pool: &PgPool, raw: &str, yes: bool) -> Outcome {
    let name = stored_name(raw)?;
    if !exists(pool, name).await.map_err(db_error)? {
        return Err(format!("Team '{name}' does not exist"));
    }
    let counts: (i64, i64, i64, i64) = sqlx::query_as(
        "select (select count(*) from dag_bundle_team where team_name = $1), \
         (select count(*) from connection where team_name = $1), \
         (select count(*) from variable where team_name = $1), \
         (select count(*) from slot_pool where team_name = $1 and pool <> $2)",
    )
    .bind(name)
    .bind(default_pool(name))
    .fetch_one(pool)
    .await
    .map_err(db_error)?;
    let associations: Vec<String> = [
        (counts.0, "DAG bundle(s)"),
        (counts.1, "connection(s)"),
        (counts.2, "variable(s)"),
        (counts.3, "pool(s)"),
    ]
    .iter()
    .filter(|(count, _)| *count > 0)
    .map(|(count, what)| format!("{count} {what}"))
    .collect();
    if !associations.is_empty() {
        return Err(format!(
            "Cannot delete team '{name}' because it is associated with: {}. \
             Please remove these associations first.",
            associations.join(", ")
        ));
    }
    if !yes {
        print!("Are you sure you want to delete team '{name}'? (y/N): ");
        let _ = std::io::stdout().flush();
        let mut answer = String::new();
        if std::io::stdin().read_line(&mut answer).unwrap_or(0) == 0 {
            return Err("EOFError: EOF when reading a line".to_string());
        }
        if !answer
            .trim_end_matches(['\r', '\n'])
            .eq_ignore_ascii_case("y")
        {
            println!("Team deletion cancelled");
            return Ok(());
        }
    }
    let write = async {
        let mut tx = pool.begin().await?;
        // The pool first: deleting the team sets its `team_name` to null.
        sqlx::query("delete from slot_pool where pool = $1 and team_name = $2")
            .bind(default_pool(name))
            .bind(name)
            .execute(&mut *tx)
            .await?;
        sqlx::query("delete from team where name = $1")
            .bind(name)
            .execute(&mut *tx)
            .await?;
        tx.commit().await
    };
    write
        .await
        .map_err(|err: sqlx::Error| format!("Failed to delete team '{name}': {err}"))?;
    println!("Team '{name}' deleted successfully");
    Ok(())
}

async fn sync(pool: &PgPool, dry_run: bool, settings: &Settings) -> Outcome {
    if !settings.multi_team {
        println!("Warning: multi-team is not enabled; nothing to synchronize.");
        return Ok(());
    }
    let configured: BTreeSet<&str> = settings
        .bundles
        .iter()
        .filter_map(|(_, team)| team.as_deref())
        .collect();
    let existing = team_names(pool, "select name from team")
        .await
        .map_err(db_error)?;
    let existing: BTreeSet<&str> = existing.iter().map(String::as_str).collect();
    let invalid: Vec<&str> = configured
        .union(&existing)
        .copied()
        .filter(|name| !valid_name(name))
        .collect();
    if !invalid.is_empty() {
        return Err(format!(
            "Invalid team name(s): {}. Team names must match regex {NAME_PATTERN}. \
             Names already stored must be corrected before syncing.",
            invalid.join(", ")
        ));
    }
    let teams: Vec<&str> = configured.difference(&existing).copied().collect();
    let mut pools = Vec::new();
    for team in &configured {
        if !has_default_pool(pool, team).await.map_err(db_error)? {
            pools.push(*team);
        }
    }
    if dry_run {
        if teams.is_empty() && pools.is_empty() {
            println!("No changes to sync.");
            return Ok(());
        }
        if !teams.is_empty() {
            println!("Teams to add:");
            teams.iter().for_each(|team| println!("  - {team}"));
        }
        if !pools.is_empty() {
            println!("Default team pools to add:");
            let mut names: Vec<String> = pools.iter().map(|team| default_pool(team)).collect();
            names.sort();
            names.iter().for_each(|name| println!("  - {name}"));
        }
        return Ok(());
    }
    let write = async {
        let mut tx = pool.begin().await?;
        for team in &teams {
            sqlx::query("insert into team (name) values ($1)")
                .bind(*team)
                .execute(&mut *tx)
                .await?;
        }
        for team in &pools {
            create_default_pool(&mut tx, team, settings.pool_slots).await?;
        }
        tx.commit().await
    };
    write
        .await
        .map_err(|err: sqlx::Error| format!("Failed to sync teams: {err}"))?;
    if !teams.is_empty() {
        println!("{} teams added.", teams.len());
    }
    Ok(())
}

async fn verify(pool: &PgPool, settings: &Settings) -> Outcome {
    if !settings.multi_team {
        println!("Multi-team is not enabled.");
        return Ok(());
    }
    let teams = team_names(pool, "select name from team")
        .await
        .map_err(db_error)?;
    let mut issues = Vec::new();
    for team in &teams {
        if !has_default_pool(pool, team).await.map_err(db_error)? {
            issues.push(format!(
                "Team '{team}' is missing default pool '{}'.",
                default_pool(team)
            ));
        }
    }
    for (bundle, team) in &settings.bundles {
        if let Some(team) = team
            && !team.is_empty()
            && !teams.contains(team)
        {
            issues.push(format!(
                "DAG bundle '{bundle}' references unknown team '{team}'."
            ));
        }
    }
    if issues.is_empty() {
        println!("Verification succeeded.");
        return Ok(());
    }
    println!("Verification failed.\n");
    issues.iter().for_each(|issue| println!("✗ {issue}"));
    Err(String::new())
}

/// Rich reads `[...]` as markup and `:name:` as an emoji inside a cell.
fn plain_cell(cell: &str) -> bool {
    !cell.contains('[') && cell.matches(':').count() < 2
}

async fn inspect_row(pool: &PgPool, name: &str) -> Result<Vec<String>, sqlx::Error> {
    let mut row = vec![name.to_string()];
    for sql in [
        "select dag_bundle_name from dag_bundle_team where team_name = $1 order by 1",
        "select pool from slot_pool where team_name = $1 order by 1",
        "select conn_id from connection where team_name = $1 order by 1",
        "select key from variable where team_name = $1 order by 1",
    ] {
        let values: Vec<String> = sqlx::query_scalar(sql).bind(name).fetch_all(pool).await?;
        row.push(values.join(","));
    }
    Ok(row)
}

/// `None` leaves the invocation to the original CLI.
pub(crate) async fn run(args: &[String]) -> Option<i32> {
    let command = parse(args)?;
    let settings = settings(&command)?;
    let pool = airflow_db::pool().await?;

    // The tables are read before the audit row, so that a cell Rich would rewrite can still go
    // to the original CLI, which logs for itself.
    let table: Option<(Vec<&str>, Vec<Vec<String>>)> = match &command {
        Command::List => {
            let names = team_names(pool, "select name from team order by name")
                .await
                .ok()?;
            let rows = names.into_iter().map(|name| vec![name]).collect();
            Some((vec!["name"], rows))
        }
        Command::Inspect(raw) if settings.multi_team => {
            let name = raw.trim();
            if !name.is_empty() && exists(pool, name).await.ok()? {
                let headers = vec!["name", "dag_bundles", "pools", "connections", "variables"];
                Some((headers, vec![inspect_row(pool, name).await.ok()?]))
            } else {
                None
            }
        }
        _ => None,
    };
    if let Some((_, rows)) = &table
        && !rows.iter().flatten().all(|cell| plain_cell(cell))
    {
        return None;
    }

    action_log(pool, &command).await;
    let outcome = if let Some((headers, rows)) = table {
        print!("{}", airflow_cli_dags::render(&headers, &rows));
        Ok(())
    } else {
        match &command {
            Command::Create(name) => create(pool, name, &settings).await,
            Command::Delete { name, yes } => delete(pool, name, *yes).await,
            Command::Sync { dry_run } => sync(pool, *dry_run, &settings).await,
            Command::Verify => verify(pool, &settings).await,
            Command::Inspect(_) if !settings.multi_team => {
                println!("Multi-team is not enabled.");
                Ok(())
            }
            // No row: the name is empty or unknown.
            Command::Inspect(raw) => Err(stored_name(raw).map_or_else(
                |message| message,
                |name| format!("Team '{name}' does not exist"),
            )),
            Command::List => Ok(()),
        }
    };
    Some(match outcome {
        Ok(()) => 0,
        Err(message) => {
            if !message.is_empty() {
                eprintln!("{message}");
            }
            1
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn args(line: &str) -> Vec<String> {
        line.split_whitespace().map(str::to_string).collect()
    }

    #[test]
    fn parses_the_native_forms_only() {
        assert_eq!(
            parse(&args("delete team_a -y")),
            Some(Command::Delete {
                name: "team_a".to_string(),
                yes: true
            })
        );
        assert_eq!(parse(&args("list -o table")), Some(Command::List));
        assert_eq!(
            parse(&args("sync --dry-run")),
            Some(Command::Sync { dry_run: true })
        );
        for line in [
            "list -o json",
            "create",
            "create a b",
            "verify x",
            "sync -v",
        ] {
            assert_eq!(parse(&args(line)), None, "{line}");
        }
    }

    #[test]
    fn team_names_follow_the_reference_pattern() {
        for name in ["abc", "team_a", "a-1", &"x".repeat(50)] {
            assert!(valid_name(name), "{name}");
        }
        for name in ["ab", "Team", "a__b", "a b", "abc\n", &"x".repeat(51)] {
            assert!(!valid_name(name), "{name}");
        }
    }

    #[test]
    fn bundle_list_reads_teams_and_refuses_what_the_reference_validates() {
        let local = "airflow.dag_processing.bundles.local.LocalDagBundle";
        let raw = format!(
            r#"[{{"name": "a", "classpath": "{local}", "team_name": "red"}},
                {{"name": "b", "classpath": "{local}", "kwargs": {{}}}}]"#
        );
        assert_eq!(
            bundle_teams(&raw),
            Some(vec![
                ("a".to_string(), Some("red".to_string())),
                ("b".to_string(), None)
            ])
        );
        let twice = format!(
            r#"[{{"name": "a", "classpath": "{local}"}}, {{"name": "a", "classpath": "{local}"}}]"#
        );
        for raw in [&twice, r#"[{"name": "a", "classpath": "x.Y"}]"#, "{}"] {
            assert_eq!(bundle_teams(raw), None, "{raw}");
        }
    }

    #[test]
    fn argv_prints_like_python() {
        assert_eq!(
            python_list(&args("airflow teams list")),
            "['airflow', 'teams', 'list']"
        );
    }
}
