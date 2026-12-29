//! `serialized_dag` rows written by Airflow with `[core] compress_serialized_dags = True`.
//!
//! Airflow stores the document as `zlib(json.dumps(data, sort_keys=True))` in
//! `data_compressed` and leaves `data` as JSON `null` (`models/serialized_dag.py:360-369`). The
//! Rust stack writes and reads the uncompressed `data` column, so every component rewrites the
//! compressed rows in place before serving. The rewrite keeps `id`, `dag_hash`, `created_at`,
//! `last_updated` and the `dag_version` row untouched, and is safe to run from several components
//! at once: each update only matches the exact compressed blob it decoded.

use std::io::Read;

use flate2::read::ZlibDecoder;
use serde_json::Value;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};

/// About the `jsonb` limit (`1 GiB` minus overhead): a larger decompressed document could never
/// be stored in `data` anyway. The cap also bounds memory on a malformed zlib bomb; one compressed
/// row is decoded at a time.
pub const MAX_DECOMPRESSED_BYTES: usize = 256 * 1024 * 1024;

const BATCH_SIZE: i64 = 100;

/// Decode one `serialized_dag.data_compressed` blob into the JSON document stored in `data`.
pub fn decode_compressed_payload(blob: &[u8]) -> Result<Value, String> {
    decode_with_limit(blob, MAX_DECOMPRESSED_BYTES)
}

/// The document of a `serialized_dag` row selected as `data, data_compressed`: `data`, else the
/// compressed payload. A process only rewrites compressed rows when its pool is created, so a row
/// written after that is still compressed. An unreadable payload is an error, never an empty Dag.
pub fn serialized_row_data(row: &PgRow) -> Result<Option<Value>, sqlx::Error> {
    let data: Option<Value> = row.try_get("data")?;
    if let Some(data) = data.filter(|data| !data.is_null()) {
        return Ok(Some(data));
    }
    serialized_row_compressed(row)
}

/// The decoded `data_compressed` of a row, `None` for a plain one. For readers that project parts
/// of `data` in SQL: those are null on a compressed row, so select `data_compressed` beside them.
pub fn serialized_row_compressed(row: &PgRow) -> Result<Option<Value>, sqlx::Error> {
    row.try_get::<Option<Vec<u8>>, _>("data_compressed")?
        .map(|blob| decode_compressed_payload(&blob).map_err(sqlx::Error::Protocol))
        .transpose()
}

/// The `dag` of a row selected as `data->'dag' as dag, data_compressed`. A row without one is an
/// error, never an empty Dag.
pub fn serialized_row_dag(row: &PgRow) -> Result<Value, sqlx::Error> {
    match serialized_row_compressed(row)? {
        Some(mut document) => document
            .get_mut("dag")
            .map(Value::take)
            .ok_or_else(|| sqlx::Error::Protocol("serialized Dag has no 'dag'".to_string())),
        None => row.try_get("dag"),
    }
}

fn decode_with_limit(blob: &[u8], limit: usize) -> Result<Value, String> {
    let decoder = ZlibDecoder::new(blob);
    let mut limited = decoder.take(limit as u64 + 1);
    let mut bytes = Vec::new();
    limited
        .read_to_end(&mut bytes)
        .map_err(|err| format!("zlib decompression failed: {err}"))?;
    if bytes.len() > limit {
        return Err(format!(
            "decompressed payload exceeds {limit} bytes (possible zlib bomb)"
        ));
    }
    let value: Value =
        serde_json::from_slice(&bytes).map_err(|err| format!("invalid serialized JSON: {err}"))?;
    if contains_nul(&value) {
        return Err("payload contains \\u0000, which jsonb cannot store".to_string());
    }
    Ok(value)
}

fn contains_nul(value: &Value) -> bool {
    match value {
        Value::String(text) => text.contains('\0'),
        Value::Array(items) => items.iter().any(contains_nul),
        Value::Object(map) => map
            .iter()
            .any(|(key, item)| key.contains('\0') || contains_nul(item)),
        _ => false,
    }
}

/// Rewrite every compressed `serialized_dag` row (all `dag_version`s) to `data`, in bounded
/// batches and one blob at a time. Returns how many rows were rewritten.
///
/// Corrupt, NUL-bearing and oversized payloads are logged with their `dag_id` and version and
/// left compressed; they never stop the sweep or lose the row.
pub async fn decompress_serialized_dags(pool: &PgPool) -> Result<usize, sqlx::Error> {
    let pending: bool = sqlx::query_scalar(
        "select exists(select 1 from serialized_dag where data_compressed is not null)",
    )
    .fetch_one(pool)
    .await?;
    if !pending {
        return Ok(0);
    }

    let mut rewritten = 0;
    let mut last_id: Option<String> = None;
    loop {
        let rows = if let Some(last) = &last_id {
            sqlx::query(
                r#"
                select s.id::text as id, s.dag_id, v.version_number
                  from serialized_dag s
                  join dag_version v on v.id = s.dag_version_id
                 where s.data_compressed is not null and s.id > $1::uuid
                 order by s.id
                 limit $2
                "#,
            )
            .bind(last)
            .bind(BATCH_SIZE)
            .fetch_all(pool)
            .await?
        } else {
            sqlx::query(
                r#"
                select s.id::text as id, s.dag_id, v.version_number
                  from serialized_dag s
                  join dag_version v on v.id = s.dag_version_id
                 where s.data_compressed is not null
                 order by s.id
                 limit $1
                "#,
            )
            .bind(BATCH_SIZE)
            .fetch_all(pool)
            .await?
        };
        if rows.is_empty() {
            break;
        }
        for row in &rows {
            let id: String = row.try_get("id")?;
            let dag_id: String = row.try_get("dag_id")?;
            let version_number: i32 = row.try_get("version_number")?;
            last_id = Some(id.clone());

            let blob: Option<Vec<u8>> = sqlx::query_scalar(
                "select data_compressed from serialized_dag \
                 where id = $1::uuid and data_compressed is not null",
            )
            .bind(&id)
            .fetch_optional(pool)
            .await?;
            let Some(blob) = blob else {
                continue;
            };
            let data = match decode_compressed_payload(&blob) {
                Ok(data) => data,
                Err(reason) => {
                    log_skipped(&dag_id, version_number, &reason);
                    continue;
                }
            };
            let result = sqlx::query(
                "update serialized_dag set data = $2, data_compressed = null \
                 where id = $1::uuid and data_compressed = $3",
            )
            .bind(&id)
            .bind(&data)
            .bind(blob.as_slice())
            .execute(pool)
            .await;
            match result {
                Ok(done) => {
                    if done.rows_affected() > 0 {
                        rewritten += 1;
                    }
                }
                Err(err) if is_row_data_error(&err) => {
                    log_skipped(
                        &dag_id,
                        version_number,
                        &format!("database rejected payload: {err}"),
                    );
                }
                Err(err) => return Err(err),
            }
        }
    }
    Ok(rewritten)
}

fn is_row_data_error(err: &sqlx::Error) -> bool {
    let Some(code) = err
        .as_database_error()
        .and_then(|error| error.code())
        .map(|code| code.into_owned())
    else {
        return false;
    };
    code.starts_with("22") || code.starts_with("54")
}

pub(crate) fn is_missing_table(err: &sqlx::Error) -> bool {
    err.as_database_error()
        .and_then(|error| error.code())
        .is_some_and(|code| code == "42P01")
}

fn log_skipped(dag_id: &str, version_number: i32, reason: &str) {
    eprintln!(
        "airflow: serialized_dag {dag_id} version {version_number}: {reason}; leaving compressed row in place"
    );
}

#[cfg(test)]
mod tests {
    use std::io::Write;

    use flate2::write::ZlibEncoder;
    use serde_json::json;

    use super::*;

    fn compress(bytes: &[u8]) -> Vec<u8> {
        let mut encoder = ZlibEncoder::new(Vec::new(), flate2::Compression::default());
        encoder.write_all(bytes).expect("compress");
        encoder.finish().expect("finish")
    }

    #[test]
    fn decodes_a_zlib_document() {
        let document = json!({"__version": 3, "dag": {"dag_id": "canary", "tasks": []}});
        let blob = compress(document.to_string().as_bytes());
        assert_eq!(decode_compressed_payload(&blob).expect("decode"), document);
    }

    #[test]
    fn rejects_a_corrupt_blob() {
        let error = decode_compressed_payload(b"not zlib").expect_err("must fail");
        assert!(error.contains("zlib"), "{error}");
    }

    #[test]
    fn rejects_non_json_payloads() {
        let error = decode_compressed_payload(&compress(b"not json")).expect_err("must fail");
        assert!(error.contains("invalid serialized JSON"), "{error}");
    }

    #[test]
    fn rejects_nul_in_values_and_keys() {
        for document in [
            br#"{"dag":{"doc_md":"nul\u0000byte"}}"#.as_slice(),
            br#"{"\u0000key":"value"}"#.as_slice(),
        ] {
            let error = decode_compressed_payload(&compress(document)).expect_err("must fail");
            assert!(error.contains("\\u0000"), "{error}");
        }
    }

    #[test]
    fn caps_the_decompressed_size() {
        let bytes = serde_json::to_vec(&json!({"blob": "x".repeat(2000)})).expect("json");
        let blob = compress(&bytes);
        let limit = bytes.len();
        let error = decode_with_limit(&blob, limit - 1).expect_err("must fail");
        assert!(
            error.contains(&format!("exceeds {} bytes", limit - 1)),
            "{error}"
        );
        assert!(decode_with_limit(&blob, limit).is_ok());
    }
}
