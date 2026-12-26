//! Throwaway PostgreSQL databases for ignored integration tests.
//!
//! The server comes from the test's own variable, never from the Airflow installation DSN. Each
//! guard creates one uniquely named database and drops it when it goes away, on success and on
//! panic, so a failing test does not leak a database either.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use sqlx::PgPool;

/// Disambiguates databases created in the same process: the system clock is only
/// microsecond-granular on some platforms, so parallel tests can read the same timestamp.
static NEXT: AtomicU64 = AtomicU64::new(0);

/// A database created for one test and dropped when the guard is dropped.
pub struct ScratchDatabase {
    server_dsn: String,
    name: String,
    pool: PgPool,
}

impl ScratchDatabase {
    /// Creates a uniquely named empty database on the server in `server_dsn` and connects to it.
    pub async fn new(server_dsn: &str) -> Self {
        let admin = PgPool::connect(server_dsn)
            .await
            .expect("connect to the test PostgreSQL server");
        let unique = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .expect("clock")
            .as_nanos();
        let sequence = NEXT.fetch_add(1, Ordering::Relaxed);
        let name = format!("scratch_{}_{unique}_{sequence}", std::process::id());
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!("create database {name}")))
            .execute(&admin)
            .await
            .expect("create scratch database");
        // Test support only: a test that writes while another connection holds a row lock fails
        // after ten seconds instead of hanging.
        sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
            "alter database {name} set lock_timeout = '10s'"
        )))
        .execute(&admin)
        .await
        .expect("scratch lock timeout");
        let options: sqlx::postgres::PgConnectOptions =
            server_dsn.parse().expect("test DSN is a PostgreSQL URL");
        let pool = PgPool::connect_with(options.database(&name))
            .await
            .expect("connect scratch database");
        Self {
            server_dsn: server_dsn.to_string(),
            name,
            pool,
        }
    }

    /// Creates the scratch database and loads the Airflow metadata schema into it.
    pub async fn migrated(server_dsn: &str) -> Self {
        let database = Self::new(server_dsn).await;
        let schema = format!(
            "{}\nset search_path to public;\n",
            include_str!("../assets/schema.sql")
        );
        sqlx::raw_sql(sqlx::AssertSqlSafe(schema))
            .execute(&database.pool)
            .await
            .expect("scratch schema");
        database
    }

    /// The DSN of the scratch database, on the same server and with the same credentials.
    pub fn dsn(&self) -> String {
        let (scheme, rest) = self
            .server_dsn
            .split_once("://")
            .unwrap_or(("postgres", self.server_dsn.as_str()));
        let (rest, query) = rest.split_once('?').unwrap_or((rest, ""));
        let authority = rest.split('/').next().unwrap_or(rest);
        match query.is_empty() {
            true => format!("{scheme}://{authority}/{}", self.name),
            false => format!("{scheme}://{authority}/{}?{query}", self.name),
        }
    }

    /// The pool connected to the scratch database.
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }
}

impl Drop for ScratchDatabase {
    fn drop(&mut self) {
        let dsn = self.server_dsn.clone();
        let name = self.name.clone();
        let _ = std::thread::spawn(move || {
            let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
            else {
                eprintln!("scratch database {name} left behind: no runtime");
                return;
            };
            runtime.block_on(async move {
                let Ok(admin) = PgPool::connect(&dsn).await else {
                    eprintln!("scratch database {name} left behind: cannot connect to {dsn}");
                    return;
                };
                if let Err(err) = sqlx::raw_sql(sqlx::AssertSqlSafe(format!(
                    "drop database if exists {name} with (force)"
                )))
                .execute(&admin)
                .await
                {
                    eprintln!("scratch database {name} left behind: {err}");
                }
                admin.close().await;
            });
        })
        .join();
    }
}
