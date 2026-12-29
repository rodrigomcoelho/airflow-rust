//! Metadata database: DSN resolution, job rows and the `/api/v2/monitor/health` snapshot.

pub mod compressed;
pub mod line_child;
pub mod listeners;
pub mod port;
#[cfg(any(test, feature = "test-support"))]
pub mod scratch;
pub mod upgrade;
pub mod xcom;

pub use compressed::{
    MAX_DECOMPRESSED_BYTES, decode_compressed_payload, decompress_serialized_dags,
    serialized_row_compressed, serialized_row_dag, serialized_row_data,
};
pub use port::{
    HealthResponse, Migrate, ResetOutcome, configured_dsn, database_url, health, lazy_pool,
    mask_dsn, migrate, migrate_banner, migrate_done_line, pool, reset, revoke, revoked,
    sync_fab_permissions,
};
pub use upgrade::MigrateError;
