use es_dcb_core::DcbError;
use sqlx::SqlitePool;

/// Current schema version stored in `dcb_schema_meta`. Never written to `user_version`.
pub const SCHEMA_VERSION: i64 = 1;

/// DDL for `events`, `event_tags`, counters, and indexes.
pub const SQL_SCHEMA: &str = include_str!("../sql/001_schema.sql");

/// Idempotently creates tables, indexes, and seed counter rows under `BEGIN IMMEDIATE`.
pub async fn apply_schema(pool: &SqlitePool) -> Result<(), DcbError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| DcbError::Database(format!("BEGIN schema init failed: {e}")))?;

    // SQLite prepares one statement at a time; run each DDL fragment separately.
    for stmt in schema_statements(SQL_SCHEMA) {
        sqlx::query(stmt)
            .execute(&mut *tx)
            .await
            .map_err(|e| DcbError::Database(format!("apply sqlite schema failed: {e}")))?;
    }

    let version: i64 = sqlx::query_scalar("SELECT version FROM dcb_schema_meta WHERE id = 1")
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| DcbError::Database(format!("read schema version failed: {e}")))?;

    if version > SCHEMA_VERSION {
        return Err(DcbError::Database(format!(
            "SQLite schema version {version} is newer than supported {SCHEMA_VERSION}"
        )));
    }

    tx.commit()
        .await
        .map_err(|e| DcbError::Database(format!("COMMIT schema init failed: {e}")))?;

    Ok(())
}

fn schema_statements(sql: &str) -> impl Iterator<Item = &str> {
    sql.split(';').filter_map(|fragment| {
        let trimmed = fragment.trim();
        if trimmed.is_empty() {
            return None;
        }
        let has_sql = trimmed.lines().any(|line| {
            let line = line.trim_start();
            !line.is_empty() && !line.starts_with("--")
        });
        has_sql.then_some(trimmed)
    })
}
