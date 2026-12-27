//! Celery result-backend rows (`celery_taskmeta`) for the native worker.
//!
//! Sources: `providers/celery/.../default_celery.py:130-160` (result backend: `[celery]
//! result_backend`, else `db+[database] sql_alchemy_conn`), celery 5.6.3 `backends/database/
//! models.py` (`Task`: `result` is a `PickleType`, `date_done` a naive `DateTime`) and
//! `backends/base.py` (`_get_result_meta`: `date_done` only in READY states, exception payload
//! `{exc_type, exc_message, exc_module}`), `app/trace.py` (STARTED only with `track_started`,
//! `Ignore` stores nothing).

use sqlx::PgPool;

/// Where the Celery results of this deployment live.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultBackend {
    /// A PostgreSQL result backend (`db+postgresql...`), normalized to a sqlx DSN.
    Database(String),
    /// Anything else, reduced to its scheme: the full URL may carry a password.
    Unsupported(String),
}

impl ResultBackend {
    /// `[celery] result_backend`, else `db+[database] sql_alchemy_conn`.
    pub fn from_config() -> Self {
        let metadata = airflow_db::configured_dsn();
        Self::parse(
            airflow_config::get("celery", "result_backend").as_deref(),
            &metadata,
        )
    }

    pub fn parse(configured: Option<&str>, metadata_dsn: &str) -> Self {
        let Some(raw) = configured.map(str::trim).filter(|value| !value.is_empty()) else {
            return Self::Database(airflow_db::port::normalize_dsn(metadata_dsn));
        };
        let Some(rest) = raw.strip_prefix("db+") else {
            return Self::Unsupported(scheme(raw));
        };
        let backend = rest.split("://").next().unwrap_or(rest);
        let engine = backend.split('+').next().unwrap_or(backend);
        if matches!(engine, "postgres" | "postgresql") {
            Self::Database(airflow_db::port::normalize_dsn(rest))
        } else {
            Self::Unsupported(scheme(raw))
        }
    }

    pub fn dsn(&self) -> Option<&str> {
        match self {
            Self::Database(dsn) => Some(dsn),
            Self::Unsupported(_) => None,
        }
    }

    /// One startup line for the worker and the scheduler, without any credential.
    pub fn startup_line(&self) -> String {
        match self {
            Self::Database(dsn) => {
                format!(
                    "result backend {} (celery_taskmeta)",
                    airflow_db::mask_dsn(dsn)
                )
            }
            Self::Unsupported(scheme) => format!(
                "result backend {scheme} is not supported: Celery result tools and \
                 executor-event recovery are disabled"
            ),
        }
    }
}

fn scheme(value: &str) -> String {
    value
        .split("://")
        .next()
        .unwrap_or(value)
        .trim_end_matches(':')
        .to_string()
}

/// `[celery] task_track_started` (Airflow's default is True).
pub fn task_track_started() -> bool {
    airflow_config::get("celery", "task_track_started")
        .and_then(|value| airflow_config::parse_bool(&value))
        .unwrap_or(true)
}

/// One row as Celery's `DatabaseBackend` writes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CeleryResult {
    pub status: &'static str,
    /// Pickled through the `PickleType` column: Python `pickle.loads` must accept it.
    pub result: Vec<u8>,
    pub traceback: Option<String>,
}

impl CeleryResult {
    /// `mark_as_started`: `{'pid': pid, 'hostname': hostname}`.
    pub fn started(pid: u32, hostname: &str) -> Self {
        Self {
            status: "STARTED",
            result: Pickle::Dict(vec![
                ("pid", Pickle::Int(i64::from(pid))),
                ("hostname", Pickle::Str(hostname)),
            ])
            .encode(),
            traceback: None,
        }
    }

    /// `mark_as_done`: the wrapper's return value (`execute_workload` returns None).
    pub fn success() -> Self {
        Self {
            status: "SUCCESS",
            result: Pickle::None.encode(),
            traceback: None,
        }
    }

    /// `mark_as_failure`: Celery's exception payload plus the traceback text. The message is
    /// sanitized: PostgreSQL text columns refuse a NUL byte and a traceback can be unbounded.
    pub fn failure(message: &str) -> Self {
        let message = sanitized(message);
        Self {
            status: "FAILURE",
            result: Pickle::Dict(vec![
                ("exc_type", Pickle::Str("RuntimeError")),
                ("exc_message", Pickle::List(vec![Pickle::Str(&message)])),
                ("exc_module", Pickle::Str("builtins")),
            ])
            .encode(),
            traceback: Some(message),
        }
    }

    /// `mark_as_revoked`: what a worker records for a task it was told to discard.
    pub fn revoked() -> Self {
        Self {
            status: "REVOKED",
            result: Pickle::Dict(vec![
                ("exc_type", Pickle::Str("TaskRevokedError")),
                ("exc_message", Pickle::List(vec![Pickle::Str("revoked")])),
                ("exc_module", Pickle::Str("celery.exceptions")),
            ])
            .encode(),
            traceback: None,
        }
    }

    /// A READY state: `date_done` is written and the result never returns to STARTED.
    pub fn is_terminal(&self) -> bool {
        matches!(self.status, "SUCCESS" | "FAILURE" | "REVOKED")
    }
}

/// Longest message stored: the traceback column is text and only the head is useful.
const MAX_MESSAGE_CHARS: usize = 4000;

/// A message a PostgreSQL text column accepts: no NUL byte, bounded length.
fn sanitized(message: &str) -> String {
    let clean: String = message
        .chars()
        .filter(|character| *character != '\0')
        .collect();
    if clean.chars().count() <= MAX_MESSAGE_CHARS {
        return clean;
    }
    let head: String = clean.chars().take(MAX_MESSAGE_CHARS).collect();
    format!("{head}... (truncated)")
}

/// The subset of Python's pickle protocol 2 that the result column needs. Python's own
/// pickler emits memo opcodes; leaving them out is valid and keeps the encoder tiny.
#[derive(Debug, Clone, PartialEq, Eq)]
enum Pickle<'a> {
    None,
    Int(i64),
    Str(&'a str),
    List(Vec<Pickle<'a>>),
    Dict(Vec<(&'a str, Pickle<'a>)>),
}

impl Pickle<'_> {
    fn encode(&self) -> Vec<u8> {
        let mut out = vec![0x80, 0x02];
        self.write(&mut out);
        out.push(b'.');
        out
    }

    fn write(&self, out: &mut Vec<u8>) {
        match self {
            Self::None => out.push(b'N'),
            Self::Int(value) => {
                out.push(b'J');
                out.extend_from_slice(&(*value as i32).to_le_bytes());
            }
            Self::Str(value) => {
                out.push(b'X');
                out.extend_from_slice(&(value.len() as u32).to_le_bytes());
                out.extend_from_slice(value.as_bytes());
            }
            Self::List(items) => {
                out.push(b']');
                if !items.is_empty() {
                    out.push(b'(');
                    for item in items {
                        item.write(out);
                    }
                    out.push(b'e');
                }
            }
            Self::Dict(entries) => {
                out.push(b'}');
                if !entries.is_empty() {
                    out.push(b'(');
                    for (key, value) in entries {
                        Pickle::Str(key).write(out);
                        value.write(out);
                    }
                    out.push(b'u');
                }
            }
        }
    }
}

/// Upsert one result row the way `DatabaseBackend._store_result` does: the unique `task_id`
/// selects the row, `id` comes from the sequence (the column has no server default) and only
/// the columns Celery writes without `result_extended` are touched. A STARTED row never
/// replaces a READY one, so a redelivery cannot erase a finished result.
pub async fn store(pool: &PgPool, task_id: &str, result: &CeleryResult) -> Result<(), sqlx::Error> {
    sqlx::query(
        r#"
        insert into celery_taskmeta (id, task_id, status, result, date_done, traceback)
        values (nextval('task_id_sequence'), $1, $2, $3,
                case when $2 in ('SUCCESS', 'FAILURE', 'REVOKED')
                     then (now() at time zone 'utc') end,
                $4)
        on conflict (task_id) do update
           set status = excluded.status,
               result = excluded.result,
               date_done = excluded.date_done,
               traceback = excluded.traceback
         where excluded.status <> 'STARTED'
            or celery_taskmeta.status not in ('SUCCESS', 'FAILURE', 'REVOKED')
        "#,
    )
    .bind(task_id)
    .bind(result.status)
    .bind(&result.result)
    .bind(result.traceback.as_deref())
    .execute(pool)
    .await?;
    Ok(())
}

/// One terminal row read by the scheduler. `result` is never selected: Rust does not unpickle
/// Python objects; the traceback carries the message.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TerminalRow {
    pub task_id: String,
    pub status: String,
    pub traceback: Option<String>,
}

/// The Celery states the scheduler acts on (`READY_STATES`, minus the ones it cannot know).
pub const TERMINAL_STATUSES: [&str; 3] = ["SUCCESS", "FAILURE", "REVOKED"];

/// Batch read for the scheduler: one query for every live external id, using the unique
/// `task_id` index. A malformed row (unexpected status) is filtered in SQL, so one odd row
/// cannot end the pass.
pub async fn read_terminal(
    pool: &PgPool,
    task_ids: &[String],
) -> Result<Vec<TerminalRow>, sqlx::Error> {
    let rows = sqlx::query(
        r#"
        select task_id, status, traceback
          from celery_taskmeta
         where task_id = any($1) and status in ('SUCCESS', 'FAILURE', 'REVOKED')
         order by task_id
        "#,
    )
    .bind(task_ids)
    .fetch_all(pool)
    .await?;
    use sqlx::Row as _;
    Ok(rows
        .into_iter()
        .map(|row| TerminalRow {
            task_id: row.get("task_id"),
            status: row.get("status"),
            traceback: row.get("traceback"),
        })
        .collect())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_default_backend_is_the_metadata_database() {
        let backend = ResultBackend::parse(None, "postgresql+psycopg://a:b@h/db");
        assert_eq!(
            backend,
            ResultBackend::Database("postgres://a:b@h/db".to_string())
        );
        assert_eq!(
            ResultBackend::parse(Some("  "), "postgres://a/b"),
            ResultBackend::Database("postgres://a/b".to_string())
        );
    }

    #[test]
    fn db_postgres_backends_are_normalized() {
        for value in [
            "db+postgresql://a:b@h/db",
            "db+postgresql+psycopg://a:b@h/db",
            "db+postgresql+psycopg2://a:b@h/db",
            "db+postgres://a:b@h/db",
        ] {
            assert_eq!(
                ResultBackend::parse(Some(value), "postgres://x/y"),
                ResultBackend::Database("postgres://a:b@h/db".to_string()),
                "{value}"
            );
        }
    }

    #[test]
    fn other_backends_keep_only_their_scheme() {
        for (value, scheme) in [
            ("redis://:s3cret@h:6379/0", "redis"),
            ("rpc://", "rpc"),
            ("db+mysql://u:p@h/db", "db+mysql"),
            ("disabled://", "disabled"),
        ] {
            let backend = ResultBackend::parse(Some(value), "postgres://x/y");
            assert_eq!(backend, ResultBackend::Unsupported(scheme.to_string()));
            assert_eq!(backend.dsn(), None);
            assert!(!backend.startup_line().contains("s3cret"), "{value}");
        }
    }

    #[test]
    fn the_startup_line_masks_the_password() {
        let backend = ResultBackend::parse(Some("db+postgresql://u:s3cret@h/db"), "");
        let line = backend.startup_line();
        assert!(line.contains("postgres://u:***@h/db"), "{line}");
        assert!(line.contains("celery_taskmeta"), "{line}");
        assert!(!line.contains("s3cret"), "{line}");
        let unsupported = ResultBackend::parse(Some("redis://:s3cret@h/0"), "");
        assert!(!unsupported.startup_line().contains("s3cret"));
        assert!(unsupported.startup_line().contains("not supported"));
    }

    #[test]
    fn terminal_rows_are_the_ready_states_celery_stores() {
        assert!(CeleryResult::success().is_terminal());
        assert!(CeleryResult::failure("x").is_terminal());
        assert!(!CeleryResult::started(1, "w").is_terminal());
    }

    /// Protocol 2 without memo opcodes: the bytes Python's `pickle.loads` reads.
    #[test]
    fn pickles_match_the_hand_written_protocol() {
        assert_eq!(Pickle::None.encode(), b"\x80\x02N.".to_vec());
        assert_eq!(
            CeleryResult::started(1234, "celery@worker").result,
            b"\x80\x02}(\
              X\x03\x00\x00\x00pidJ\xd2\x04\x00\x00\
              X\x08\x00\x00\x00hostnameX\x0d\x00\x00\x00celery@worker\
              u."
            .to_vec()
        );
    }

    /// The length prefix is a byte count, not a character count, and four-byte lengths carry
    /// long messages: the exact forms the Python backend unpickles.
    #[test]
    fn unicode_and_long_messages_keep_their_byte_length() {
        let message = format!("módulo não encontrado: {}", "x".repeat(2000));
        let encoded = CeleryResult::failure(&message).result;
        let needle = message.as_bytes();
        assert!(encoded.windows(needle.len()).any(|window| window == needle));
        let length_at = encoded
            .windows(4)
            .position(|window| window == (needle.len() as u32).to_le_bytes())
            .expect("the message length prefix");
        assert_eq!(
            &encoded[length_at + 4..length_at + 4 + needle.len()],
            needle
        );
        assert!(encoded.starts_with(b"\x80\x02}("));
        assert!(encoded.ends_with(b"u."));
    }

    /// A NUL byte makes PostgreSQL refuse the text column, and a traceback can be unbounded.
    #[test]
    fn failure_messages_lose_nul_and_stay_bounded() {
        let message = format!("before\0after {}", "é".repeat(5000));
        let failure = CeleryResult::failure(&message);
        let traceback = failure.traceback.expect("traceback");
        assert!(!traceback.contains('\0'));
        assert!(traceback.starts_with("beforeafter"));
        assert!(traceback.chars().count() <= MAX_MESSAGE_CHARS + 16);
        assert!(traceback.ends_with("(truncated)"));
        let dirty = b"before\0after";
        assert!(
            !failure
                .result
                .windows(dirty.len())
                .any(|window| window == dirty),
            "the pickled message is clean too"
        );
    }

    #[test]
    fn the_failure_payload_is_celerys_exception_dict() {
        let failure = CeleryResult::failure("boom");
        assert_eq!(failure.status, "FAILURE");
        assert_eq!(failure.traceback.as_deref(), Some("boom"));
        assert!(failure.result.starts_with(b"\x80\x02}("));
        let text = String::from_utf8_lossy(&failure.result);
        assert!(text.contains("exc_type"));
        assert!(text.contains("RuntimeError"));
        assert!(text.contains("exc_module"));
        assert!(text.contains("boom"));
    }

    /// The pickle bytes are shared with the Python side through a fixture: this test pins the
    /// encoder, `harness/worker/results.sh` runs `pickle.loads` on the same bytes.
    #[test]
    fn the_shared_fixture_still_matches_the_encoder() {
        let fixture = include_str!("../../../harness/worker/fixtures/celery-pickle.hex");
        let read = |name: &str| -> Vec<u8> {
            let line = fixture
                .lines()
                .find_map(|line| line.strip_prefix(&format!("{name}=")))
                .unwrap_or_else(|| panic!("fixture {name}"));
            (0..line.len())
                .step_by(2)
                .map(|index| u8::from_str_radix(&line[index..index + 2], 16).expect("hex"))
                .collect()
        };
        let message = format!("módulo não encontrado: {}", "x".repeat(900));
        assert_eq!(
            read("started"),
            CeleryResult::started(4321, "celery@worker").result
        );
        assert_eq!(read("failure"), CeleryResult::failure(&message).result);
    }
}
