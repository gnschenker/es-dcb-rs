use es_dcb_core::DcbError;
use sqlx::SqlitePool;

/// Current schema version stored in `dcb_schema_meta`. Never written to `user_version`.
pub const SCHEMA_VERSION: i64 = 1;

/// DDL for `events`, `event_tags`, counters, and indexes.
pub const SQL_SCHEMA: &str = include_str!("../sql/001_schema.sql");

/// DDL for `projection_checkpoints`. Independent of [`SCHEMA_VERSION`].
pub const SQL_PROJECTIONS: &str = include_str!("../sql/002_projections.sql");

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

    verify_journal_mode(&mut tx).await?;

    tx.commit()
        .await
        .map_err(|e| DcbError::Database(format!("COMMIT schema init failed: {e}")))?;

    Ok(())
}

/// Idempotently creates `projection_checkpoints` under `BEGIN IMMEDIATE`.
///
/// Does not read or write `dcb_schema_meta` / [`SCHEMA_VERSION`].
pub async fn apply_projection_schema(pool: &SqlitePool) -> Result<(), DcbError> {
    let mut tx = pool
        .begin_with("BEGIN IMMEDIATE")
        .await
        .map_err(|e| DcbError::Database(format!("BEGIN projection schema init failed: {e}")))?;

    for stmt in schema_statements(SQL_PROJECTIONS) {
        sqlx::query(stmt).execute(&mut *tx).await.map_err(|e| {
            DcbError::Database(format!("apply sqlite projection schema failed: {e}"))
        })?;
    }

    tx.commit()
        .await
        .map_err(|e| DcbError::Database(format!("COMMIT projection schema init failed: {e}")))?;

    Ok(())
}

/// File databases must use WAL. In-memory databases report `memory`.
async fn verify_journal_mode(tx: &mut sqlx::Transaction<'_, sqlx::Sqlite>) -> Result<(), DcbError> {
    let mode: String = sqlx::query_scalar("PRAGMA journal_mode")
        .fetch_one(&mut **tx)
        .await
        .map_err(|e| DcbError::Database(format!("PRAGMA journal_mode failed: {e}")))?;
    match mode.to_ascii_lowercase().as_str() {
        "wal" | "memory" => Ok(()),
        other => Err(DcbError::Database(format!(
            "file databases require WAL journal mode (got {other}); \
             use SqliteEventStore::connect or configure the pool with journal_mode=WAL"
        ))),
    }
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
