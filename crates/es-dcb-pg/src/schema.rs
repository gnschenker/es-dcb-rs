use es_dcb_core::DcbError;
use sqlx::PgPool;

/// Canonical DDL for the `events` table, indexes, and autovacuum tuning.
pub const SQL_SCHEMA: &str = include_str!("../../../sql/001_schema.sql");

/// Canonical single-round-trip PL/pgSQL DCB functions (`dcb_load`, `dcb_stream`, `dcb_append`).
pub const SQL_DCB_FUNCTIONS: &str = include_str!("../../../sql/002_dcb_functions.sql");

/// Canonical DDL for `projection_checkpoints` and the `FOR EACH STATEMENT` NOTIFY trigger.
pub const SQL_PROJECTIONS: &str = include_str!("../../../sql/003_projections.sql");

/// Applies the core `events` table, indexes, and PL/pgSQL DCB functions idempotently.
///
/// Serialized with a transaction-scoped advisory lock so concurrent replicas or parallel
/// test runners never hit PostgreSQL `pg_type_typname_nsp_index` DDL races.
pub async fn apply_schema(pool: &PgPool) -> Result<(), DcbError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| DcbError::Database(format!("BEGIN schema init failed: {e}")))?;

    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('es_dcb_schema_init', 0))")
        .execute(&mut *tx)
        .await
        .map_err(|e| DcbError::Database(format!("schema init advisory lock failed: {e}")))?;

    sqlx::raw_sql(SQL_SCHEMA)
        .execute(&mut *tx)
        .await
        .map_err(|e| DcbError::Database(format!("apply 001_schema.sql failed: {e}")))?;

    sqlx::raw_sql(SQL_DCB_FUNCTIONS)
        .execute(&mut *tx)
        .await
        .map_err(|e| DcbError::Database(format!("apply 002_dcb_functions.sql failed: {e}")))?;

    tx.commit()
        .await
        .map_err(|e| DcbError::Database(format!("COMMIT schema init failed: {e}")))?;

    Ok(())
}

/// Applies the projection checkpoint table and `es_events` NOTIFY trigger idempotently.
pub async fn apply_projection_schema(pool: &PgPool) -> Result<(), DcbError> {
    let mut tx = pool
        .begin()
        .await
        .map_err(|e| DcbError::Database(format!("BEGIN projection schema init failed: {e}")))?;

    sqlx::query(
        "SELECT pg_advisory_xact_lock(hashtextextended('es_dcb_projection_schema_init', 0))",
    )
    .execute(&mut *tx)
    .await
    .map_err(|e| DcbError::Database(format!("projection schema lock failed: {e}")))?;

    sqlx::raw_sql(SQL_PROJECTIONS)
        .execute(&mut *tx)
        .await
        .map_err(|e| DcbError::Database(format!("apply 003_projections.sql failed: {e}")))?;

    tx.commit()
        .await
        .map_err(|e| DcbError::Database(format!("COMMIT projection schema init failed: {e}")))?;

    Ok(())
}
