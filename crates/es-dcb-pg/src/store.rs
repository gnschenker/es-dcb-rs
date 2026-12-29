use crate::schema::{apply_projection_schema, apply_schema};
use chrono::{DateTime, Utc};
use es_dcb_core::{
    AppendCondition, DcbError, DcbStore, LoadResult, NewEvent, Query, StoredEvent, StreamCursor,
    StreamOptions,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{Executor, PgPool, Postgres, Row, Transaction};
use std::time::{Duration, Instant};
use uuid::Uuid;

/// Runtime configuration for [`PostgresEventStore`].
#[derive(Debug, Clone)]
pub struct PostgresEventStoreConfig {
    /// Transaction-local `lock_timeout` for conditional appends (default: `"5s"`).
    pub lock_timeout: String,
    /// Transaction-local `statement_timeout` for conditional appends (default: `"30s"`).
    pub statement_timeout: String,
    /// Maximum wait time for [`PostgresEventStore::load_after_min_tx`] (default: 5s).
    pub read_own_writes_timeout: Duration,
    /// Polling interval while waiting for older transactions to pass `min_tx_id` (default: 5ms).
    pub read_own_writes_poll: Duration,
}

impl Default for PostgresEventStoreConfig {
    fn default() -> Self {
        Self {
            lock_timeout: "5s".to_string(),
            statement_timeout: "30s".to_string(),
            read_own_writes_timeout: Duration::from_secs(5),
            read_own_writes_poll: Duration::from_millis(5),
        }
    }
}

/// PostgreSQL-backed DCB event store powered by single-round-trip PL/pgSQL functions.
#[derive(Debug, Clone)]
pub struct PostgresEventStore {
    pool: PgPool,
    config: PostgresEventStoreConfig,
}

#[derive(Debug, Serialize)]
struct SqlCondition<'a> {
    items: &'a [es_dcb_core::QueryItem],
    #[serde(skip_serializing_if = "Option::is_none")]
    after_tx_id: Option<&'a str>,
    #[serde(skip_serializing_if = "Option::is_none")]
    after_pos: Option<i64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    read_xmin: Option<&'a str>,
}

#[derive(Debug, Deserialize)]
struct ConflictDetail {
    actual_tx_id: String,
    actual_position: i64,
}

impl PostgresEventStore {
    /// Creates a store with default timeouts using an existing [`PgPool`].
    #[must_use]
    pub fn new(pool: PgPool) -> Self {
        Self {
            pool,
            config: PostgresEventStoreConfig::default(),
        }
    }

    /// Creates a store with explicit timeout configuration.
    #[must_use]
    pub fn with_config(pool: PgPool, config: PostgresEventStoreConfig) -> Self {
        Self { pool, config }
    }

    /// Returns a reference to the underlying PostgreSQL connection pool.
    #[must_use]
    pub fn pool(&self) -> &PgPool {
        &self.pool
    }

    /// Idempotently creates the `events` table, indexes, and PL/pgSQL DCB functions.
    pub async fn initialize_schema(&self) -> Result<(), DcbError> {
        apply_schema(&self.pool).await
    }

    /// Idempotently creates `projection_checkpoints` and the `es_events` NOTIFY trigger.
    pub async fn initialize_projection_schema(&self) -> Result<(), DcbError> {
        apply_projection_schema(&self.pool).await
    }

    /// Executes a committed-only DCB load, guaranteeing that any transaction `<= min_tx_id`
    /// is visible before returning (clean read-own-writes without adding extra queries on
    /// reads that don't require a write watermark).
    pub async fn load_after_min_tx(
        &self,
        query: &Query,
        min_tx_id: &str,
    ) -> Result<LoadResult, DcbError> {
        let min_tx = min_tx_id.parse::<u64>().map_err(|_| {
            DcbError::InvalidTag(format!("invalid min_tx_id '{min_tx_id}': expected u64"))
        })?;

        let first = self.load(query).await?;
        let visible_xmin = first
            .position
            .read_xmin
            .as_deref()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0);

        if visible_xmin > min_tx {
            return Ok(first);
        }

        let deadline = Instant::now() + self.config.read_own_writes_timeout;
        loop {
            let passed: bool =
                sqlx::query_scalar("SELECT pg_snapshot_xmin(pg_current_snapshot()) > $1::xid8")
                    .bind(min_tx_id)
                    .fetch_one(&self.pool)
                    .await
                    .map_err(map_pg_error_simple)?;

            if passed {
                return self.load(query).await;
            }
            if Instant::now() >= deadline {
                return Err(DcbError::ReadOwnWritesTimeout {
                    tx_id: min_tx_id.to_string(),
                });
            }
            tokio::time::sleep(self.config.read_own_writes_poll).await;
        }
    }

    /// Atomically appends events **inside a caller-owned PostgreSQL transaction**.
    ///
    /// This lets applications write to side-tables (such as a GDPR personal-data vault or
    /// transactional outbox) in the exact same ACID transaction as the DCB append without
    /// connection-pool monkey-patching. If the DCB condition fails, the caller's transaction
    /// rolls back cleanly.
    pub async fn append_in_tx(
        &self,
        tx: &mut Transaction<'_, Postgres>,
        events: &[NewEvent],
        condition: Option<&AppendCondition>,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        self.append_with_executor(&mut **tx, events, condition)
            .await
    }

    async fn append_with_executor<'e, E>(
        &self,
        executor: E,
        events: &[NewEvent],
        condition: Option<&AppendCondition>,
    ) -> Result<Vec<StoredEvent>, DcbError>
    where
        E: Executor<'e, Database = Postgres>,
    {
        if events.is_empty() {
            return Err(DcbError::EmptyBatch);
        }
        for ev in events {
            ev.validate()?;
        }

        let cond_json = match condition {
            Some(cond) => {
                cond.fail_if_events_match.validate()?;
                if let Some(ref after) = cond.after
                    && !after.is_consistent()
                {
                    return Err(DcbError::InconsistentCursor {
                        cursor: after.clone(),
                    });
                }
                let payload = SqlCondition {
                    items: &cond.fail_if_events_match.items,
                    after_tx_id: cond.after.as_ref().map(|c| c.tx_id.as_str()),
                    after_pos: cond.after.as_ref().map(|c| c.global_position),
                    read_xmin: cond.after.as_ref().and_then(|c| c.read_xmin.as_deref()),
                };
                Some(serde_json::to_value(payload)?)
            }
            None => None,
        };

        let events_json = serde_json::to_value(events)?;

        let rows = sqlx::query(
            "SELECT global_position, event_id, type, data, metadata, occurred_at, tags, tx_id \
             FROM dcb_append($1, $2, $3, $4)",
        )
        .bind(events_json)
        .bind(cond_json)
        .bind(&self.config.lock_timeout)
        .bind(&self.config.statement_timeout)
        .fetch_all(executor)
        .await
        .map_err(|err| map_pg_error(err, condition))?;

        rows.iter().map(decode_stored_event).collect()
    }
}

impl DcbStore for PostgresEventStore {
    async fn load(&self, query: &Query) -> Result<LoadResult, DcbError> {
        query.validate()?;
        let items_json = serde_json::to_value(&query.items)?;

        let rows = sqlx::query(
            "SELECT global_position, event_id, type, data, metadata, occurred_at, tags, tx_id, read_xmin \
             FROM dcb_load($1)",
        )
        .bind(items_json)
        .fetch_all(&self.pool)
        .await
        .map_err(map_pg_error_simple)?;

        let mut events = Vec::with_capacity(rows.len());
        let mut read_xmin: Option<String> = None;

        for row in &rows {
            if read_xmin.is_none() {
                read_xmin = row
                    .try_get::<Option<String>, _>("read_xmin")
                    .map_err(map_pg_error_simple)?;
            }
            let pos: Option<i64> = row
                .try_get("global_position")
                .map_err(map_pg_error_simple)?;
            if pos.is_some() {
                events.push(decode_stored_event(row)?);
            }
        }

        let position = match events.last() {
            Some(last) => StreamCursor {
                tx_id: last.tx_id.clone(),
                global_position: last.global_position,
                read_xmin,
            },
            None => StreamCursor {
                tx_id: "0".to_string(),
                global_position: 0,
                read_xmin,
            },
        };

        Ok(LoadResult { events, position })
    }

    async fn load_after_min_tx(
        &self,
        query: &Query,
        min_tx_id: &str,
    ) -> Result<LoadResult, DcbError> {
        PostgresEventStore::load_after_min_tx(self, query, min_tx_id).await
    }

    async fn append(
        &self,
        events: &[NewEvent],
        condition: Option<&AppendCondition>,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        self.append_with_executor(&self.pool, events, condition)
            .await
    }

    async fn read_batch(
        &self,
        query: &Query,
        options: &StreamOptions,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        query.validate()?;
        let items_json = serde_json::to_value(&query.items)?;
        let batch_size =
            i32::try_from(options.batch_size.clamp(1, i32::MAX as usize)).unwrap_or(100);

        let rows = sqlx::query(
            "SELECT global_position, event_id, type, data, metadata, occurred_at, tags, tx_id \
             FROM dcb_stream($1, $2, $3, $4)",
        )
        .bind(items_json)
        .bind(&options.after_cursor.tx_id)
        .bind(options.after_cursor.global_position)
        .bind(batch_size)
        .fetch_all(&self.pool)
        .await
        .map_err(map_pg_error_simple)?;

        rows.iter().map(decode_stored_event).collect()
    }
}

fn decode_stored_event(row: &sqlx::postgres::PgRow) -> Result<StoredEvent, DcbError> {
    let global_position: i64 = row
        .try_get("global_position")
        .map_err(map_pg_error_simple)?;
    let event_id: Uuid = row.try_get("event_id").map_err(map_pg_error_simple)?;
    let event_type: String = row.try_get("type").map_err(map_pg_error_simple)?;
    let data: Value = row.try_get("data").map_err(map_pg_error_simple)?;
    let metadata: Option<Value> = row.try_get("metadata").map_err(map_pg_error_simple)?;
    let occurred_at: DateTime<Utc> = row.try_get("occurred_at").map_err(map_pg_error_simple)?;
    let tags: Vec<String> = row.try_get("tags").map_err(map_pg_error_simple)?;
    let tx_id: String = row.try_get("tx_id").map_err(map_pg_error_simple)?;

    Ok(StoredEvent {
        global_position,
        event_id,
        event_type,
        data,
        metadata,
        occurred_at,
        tags,
        tx_id,
    })
}

fn map_pg_error_simple(err: sqlx::Error) -> DcbError {
    map_pg_error(err, None)
}

fn map_pg_error(err: sqlx::Error, condition: Option<&AppendCondition>) -> DcbError {
    if let sqlx::Error::Database(ref db_err) = err {
        if let Some(code) = db_err.code() {
            match code.as_ref() {
                "DC001" => return DcbError::EmptyBatch,
                "DC002" => {
                    let expected = condition
                        .and_then(|c| c.after.clone())
                        .unwrap_or_else(StreamCursor::origin);
                    let actual = db_err
                        .as_error()
                        .downcast_ref::<sqlx::postgres::PgDatabaseError>()
                        .and_then(|pg| pg.detail())
                        .and_then(|detail| serde_json::from_str::<ConflictDetail>(detail).ok())
                        .map_or_else(StreamCursor::origin, |d| StreamCursor {
                            tx_id: d.actual_tx_id,
                            global_position: d.actual_position,
                            read_xmin: None,
                        });
                    return DcbError::Concurrency { expected, actual };
                }
                "DC003" => {
                    let cursor = condition
                        .and_then(|c| c.after.clone())
                        .unwrap_or_else(StreamCursor::origin);
                    return DcbError::InconsistentCursor { cursor };
                }
                "DC004" => return DcbError::EmptyQuery,
                "DC005" => return DcbError::InvalidTag(db_err.message().to_string()),
                "55P03" => return DcbError::LockTimeout(db_err.message().to_string()),
                "40P01" => return DcbError::Deadlock(db_err.message().to_string()),
                "40001" => return DcbError::SerializationFailure(db_err.message().to_string()),
                _ => {}
            }
        }
    }
    DcbError::Database(err.to_string())
}
