use crate::schema::apply_schema;
use chrono::{DateTime, Utc};
use es_dcb_core::{
    AppendCondition, DcbError, DcbStore, LoadResult, NewEvent, Query, QueryItem, StoredEvent,
    StreamCursor, StreamOptions,
};
use serde_json::Value;
use sqlx::sqlite::{
    SqliteConnectOptions, SqliteJournalMode, SqlitePoolOptions, SqliteRow, SqliteSynchronous,
};
use sqlx::{QueryBuilder, Row, Sqlite, SqlitePool, Transaction};
use std::collections::BTreeSet;
use std::path::Path;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Notify;
use uuid::Uuid;

const EVENT_COLUMNS: &str =
    "e.global_position, e.event_id, e.type, e.data, e.metadata, e.occurred_at, e.tags, e.tx_id";

/// Matches PostgreSQL `VARCHAR(255)` on `events.type`.
const MAX_EVENT_TYPE_CHARS: usize = 255;

/// Runtime configuration for [`SqliteEventStore`] convenience constructors.
///
/// [`SqliteEventStore::new`] does not mutate a caller-owned pool (busy_timeout is
/// per-connection state). Use [`SqliteEventStore::connect`] or
/// [`SqliteEventStore::in_memory`] to apply WAL / busy_timeout on a new pool.
#[derive(Debug, Clone)]
pub struct SqliteEventStoreConfig {
    /// SQLite `busy_timeout` (default: 5s, matching Postgres `lock_timeout`).
    pub busy_timeout: Duration,
    /// Pool size for [`SqliteEventStore::connect`] / [`SqliteEventStore::in_memory`].
    pub max_connections: u32,
}

impl Default for SqliteEventStoreConfig {
    fn default() -> Self {
        Self {
            busy_timeout: Duration::from_secs(5),
            max_connections: 20,
        }
    }
}

/// SQLite-backed DCB event store.
///
/// Writes take the database lock with `BEGIN IMMEDIATE` before the conflict check
/// and insert, so there is no check-then-act race. Positions and synthetic tx ids
/// are allocated inside that transaction. Unconditional appends also use
/// `BEGIN IMMEDIATE` so counter updates cannot interleave.
#[derive(Clone)]
pub struct SqliteEventStore {
    pool: SqlitePool,
    event_notify: Arc<Notify>,
    in_memory: bool,
    /// Pool max size. `0` means unknown (caller-owned pool via [`Self::new`]).
    max_connections: u32,
}

impl std::fmt::Debug for SqliteEventStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqliteEventStore")
            .field("in_memory", &self.in_memory)
            .field("max_connections", &self.max_connections)
            .finish_non_exhaustive()
    }
}

impl SqliteEventStore {
    /// Creates a store using an existing [`SqlitePool`].
    ///
    /// The pool should already use WAL (file databases), a 5s busy_timeout, and
    /// foreign keys. Prefer [`Self::connect`] or [`Self::in_memory`] when the
    /// library should configure those settings. This constructor does not
    /// mutate caller-owned connections.
    #[must_use]
    pub fn new(pool: SqlitePool) -> Self {
        Self {
            pool,
            event_notify: Arc::new(Notify::new()),
            in_memory: false,
            max_connections: 0,
        }
    }

    /// Opens (or creates) a file database with WAL, `synchronous=FULL`, and busy_timeout.
    pub async fn connect(filename: impl AsRef<Path>) -> Result<Self, DcbError> {
        Self::connect_with_config(filename, SqliteEventStoreConfig::default()).await
    }

    /// [`Self::connect`] with explicit pool settings.
    pub async fn connect_with_config(
        filename: impl AsRef<Path>,
        config: SqliteEventStoreConfig,
    ) -> Result<Self, DcbError> {
        let opts = SqliteConnectOptions::new()
            .filename(filename)
            .create_if_missing(true)
            .journal_mode(SqliteJournalMode::Wal)
            .synchronous(SqliteSynchronous::Full)
            .busy_timeout(config.busy_timeout)
            .foreign_keys(true);
        Self::pool_from_options(opts, config).await
    }

    /// In-memory database on a **single connection**.
    ///
    /// A plain `:memory:` URI is a different database per connection. This
    /// constructor uses one pool connection and disables idle / max-lifetime
    /// recycling so sqlx cannot close the only connection (which would destroy
    /// the database).
    pub async fn in_memory() -> Result<Self, DcbError> {
        Self::in_memory_with_config(SqliteEventStoreConfig::default()).await
    }

    /// [`Self::in_memory`] with explicit busy_timeout. Always `max_connections = 1`.
    pub async fn in_memory_with_config(config: SqliteEventStoreConfig) -> Result<Self, DcbError> {
        let opts = SqliteConnectOptions::new()
            .in_memory(true)
            .busy_timeout(config.busy_timeout)
            .foreign_keys(true);
        let pool = SqlitePoolOptions::new()
            .max_connections(1)
            .min_connections(1)
            .max_lifetime(None)
            .idle_timeout(None)
            .connect_with(opts)
            .await
            .map_err(|e| DcbError::Database(e.to_string()))?;
        Ok(Self {
            pool,
            event_notify: Arc::new(Notify::new()),
            in_memory: true,
            max_connections: 1,
        })
    }

    async fn pool_from_options(
        opts: SqliteConnectOptions,
        config: SqliteEventStoreConfig,
    ) -> Result<Self, DcbError> {
        let pool = SqlitePoolOptions::new()
            .max_connections(config.max_connections.max(1))
            .min_connections(1)
            .connect_with(opts)
            .await
            .map_err(|e| DcbError::Database(e.to_string()))?;
        Ok(Self {
            pool,
            event_notify: Arc::new(Notify::new()),
            in_memory: false,
            max_connections: config.max_connections.max(1),
        })
    }

    /// Returns a reference to the underlying SQLite connection pool.
    #[must_use]
    pub fn pool(&self) -> &SqlitePool {
        &self.pool
    }

    /// In-process wake-up used by [`crate::ProjectionManager`] after a standalone append commits.
    #[must_use]
    pub fn event_notify(&self) -> Arc<Notify> {
        Arc::clone(&self.event_notify)
    }

    /// `true` for [`Self::in_memory`]: the pool has a single connection and must not
    /// hold it in a background poller.
    #[must_use]
    pub fn is_in_memory(&self) -> bool {
        self.in_memory
    }

    /// Whether a dedicated `PRAGMA data_version` poller may hold one pool connection.
    ///
    /// False for in-memory, `max_connections == 1`, and caller-owned pools (`new`).
    #[must_use]
    pub fn allows_data_version_poller(&self) -> bool {
        !self.in_memory && self.max_connections > 1
    }

    /// Idempotently creates tables, indexes, and seed counter rows.
    ///
    /// File databases must already be in WAL mode (`connect` sets this).
    /// In-memory databases report `memory`, which is accepted.
    pub async fn initialize_schema(&self) -> Result<(), DcbError> {
        apply_schema(&self.pool).await
    }

    /// Idempotently creates `projection_checkpoints`. Does not change the events schema version.
    pub async fn initialize_projection_schema(&self) -> Result<(), DcbError> {
        crate::schema::apply_projection_schema(&self.pool).await
    }

    /// Rejects non-u64 `min_tx_id`, then loads. Committed SQLite events are already visible.
    pub async fn load_after_min_tx(
        &self,
        query: &Query,
        min_tx_id: &str,
    ) -> Result<LoadResult, DcbError> {
        let _: u64 = min_tx_id.parse().map_err(|_| {
            DcbError::InvalidTag(format!("invalid min_tx_id '{min_tx_id}': expected u64"))
        })?;
        self.load(query).await
    }

    /// Starts a caller-owned write transaction with `BEGIN IMMEDIATE`.
    ///
    /// Use this before [`Self::append_in_tx`]. A deferred `BEGIN` that reads first
    /// and later upgrades to a write can fail immediately with `SQLITE_BUSY` /
    /// `SQLITE_BUSY_SNAPSHOT` without waiting for `busy_timeout`.
    ///
    /// The write lock is held until this transaction commits or rolls back, so
    /// every other writer (unrelated tags, projections, schema) waits.
    pub async fn begin_immediate(&self) -> Result<Transaction<'_, Sqlite>, DcbError> {
        self.pool
            .begin_with("BEGIN IMMEDIATE")
            .await
            .map_err(map_sqlite_error)
    }

    /// Appends events inside a **caller-owned** SQLite transaction (GDPR vaults, outboxes).
    ///
    /// The side table must live in the **same SQLite file**. Start the transaction
    /// with [`Self::begin_immediate`].
    ///
    /// Unlike Postgres, a DCB error does **not** abort the outer transaction: work
    /// is wrapped in `SAVEPOINT dcb_append`, so a conflict or validation failure
    /// rolls back only the event insert. The caller's earlier statements remain.
    /// Roll back the outer transaction to discard them.
    ///
    /// Two `append_in_tx` calls in one outer transaction get **distinct** synthetic
    /// tx ids (Postgres would reuse `pg_current_xact_id()`).
    ///
    /// On the in-memory store (`max_connections = 1`), do not call other store
    /// methods while this transaction is open: they cannot acquire the only
    /// connection and wait until the pool acquire timeout, which maps to
    /// [`DcbError::Database`] rather than [`DcbError::LockTimeout`].
    ///
    /// Cancelling this future does not roll the savepoint back; drop or roll
    /// back the caller transaction before committing. If the caller still
    /// commits leftover inserts, the next append recovers ids from stored
    /// events instead of colliding on `global_position`.
    pub async fn append_in_tx(
        &self,
        tx: &mut Transaction<'_, Sqlite>,
        events: &[NewEvent],
        condition: Option<&AppendCondition>,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        validate_append(events, condition)?;
        sqlx::query("SAVEPOINT dcb_append")
            .execute(&mut **tx)
            .await
            .map_err(map_sqlite_error)?;
        match append_body(tx, events, condition).await {
            Ok(stored) => {
                sqlx::query("RELEASE SAVEPOINT dcb_append")
                    .execute(&mut **tx)
                    .await
                    .map_err(map_sqlite_error)?;
                Ok(stored)
            }
            Err(err) => {
                // ROLLBACK TO leaves the savepoint on the stack; RELEASE so the
                // name can be reused by a later append_in_tx on this connection.
                if let Err(rb) = sqlx::query("ROLLBACK TO SAVEPOINT dcb_append")
                    .execute(&mut **tx)
                    .await
                {
                    return Err(DcbError::Database(format!(
                        "append_in_tx failed ({err}); savepoint rollback also failed: {rb}"
                    )));
                }
                let _ = sqlx::query("RELEASE SAVEPOINT dcb_append")
                    .execute(&mut **tx)
                    .await;
                Err(err)
            }
        }
    }
}

impl DcbStore for SqliteEventStore {
    async fn load(&self, query: &Query) -> Result<LoadResult, DcbError> {
        query.validate()?;
        let mut tx = self.pool.begin().await.map_err(map_sqlite_error)?;

        let next_tx_id: i64 =
            sqlx::query_scalar("SELECT next_tx_id FROM dcb_counters WHERE id = 1")
                .fetch_one(&mut *tx)
                .await
                .map_err(map_sqlite_error)?;
        let read_xmin = next_tx_id.to_string();

        let events = fetch_events(&mut tx, query, None, None).await?;

        tx.commit().await.map_err(map_sqlite_error)?;

        let position = match events.last() {
            Some(last) => StreamCursor {
                tx_id: last.tx_id.clone(),
                global_position: last.global_position,
                read_xmin: Some(read_xmin),
            },
            None => StreamCursor::origin_with_xmin(read_xmin),
        };

        Ok(LoadResult { events, position })
    }

    async fn load_after_min_tx(
        &self,
        query: &Query,
        min_tx_id: &str,
    ) -> Result<LoadResult, DcbError> {
        SqliteEventStore::load_after_min_tx(self, query, min_tx_id).await
    }

    async fn append(
        &self,
        events: &[NewEvent],
        condition: Option<&AppendCondition>,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        validate_append(events, condition)?;

        // BEGIN IMMEDIATE takes the write lock before the condition check so a
        // concurrent append cannot commit between EXISTS and INSERT. Conflict
        // check runs first so failed appends do not consume tx ids. SQLITE_BUSY
        // while waiting for the lock maps to LockTimeout via map_sqlite_error.
        let mut tx = self.begin_immediate().await?;
        match append_body(&mut tx, events, condition).await {
            Ok(stored) => {
                tx.commit().await.map_err(map_sqlite_error)?;
                // Only after the caller-owned commit of a standalone append.
                // `append_in_tx` does not notify; the manager polls for those.
                self.event_notify.notify_waiters();
                Ok(stored)
            }
            Err(err) => {
                let _ = tx.rollback().await;
                Err(err)
            }
        }
    }

    async fn read_batch(
        &self,
        query: &Query,
        options: &StreamOptions,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        query.validate()?;
        parse_cursor_tx_id(&options.after_cursor.tx_id)?;
        let mut tx = self.pool.begin().await.map_err(map_sqlite_error)?;
        let events = fetch_events(
            &mut tx,
            query,
            Some(&options.after_cursor),
            Some(options.batch_size),
        )
        .await?;
        tx.commit().await.map_err(map_sqlite_error)?;
        Ok(events)
    }
}

fn validate_append(
    events: &[NewEvent],
    condition: Option<&AppendCondition>,
) -> Result<(), DcbError> {
    if events.is_empty() {
        return Err(DcbError::EmptyBatch);
    }
    for ev in events {
        ev.validate()?;
        reject_oversize_event_type(&ev.event_type)?;
    }
    if let Some(cond) = condition {
        cond.fail_if_events_match.validate()?;
        if let Some(after) = &cond.after {
            if !after.is_consistent() {
                return Err(DcbError::InconsistentCursor {
                    cursor: after.clone(),
                });
            }
            parse_cursor_tx_id(&after.tx_id)?;
        }
    }
    Ok(())
}

async fn append_body(
    tx: &mut Transaction<'_, Sqlite>,
    events: &[NewEvent],
    condition: Option<&AppendCondition>,
) -> Result<Vec<StoredEvent>, DcbError> {
    if let Some(cond) = condition
        && let Some(actual) = conflict_actual(tx, cond).await?
    {
        return Err(DcbError::Concurrency {
            expected: cond.after.clone().unwrap_or_else(StreamCursor::origin),
            actual,
        });
    }

    // Take the greater of the counter row and 1+max(stored events) so a
    // cancelled append_in_tx whose caller then commits cannot PK-wedge the
    // store. Reserve the new range *before* inserting so a cancel between
    // reserve and insert only leaves unused ids, not occupied PKs.
    let (tx_id, mut pos): (i64, i64) = sqlx::query_as(
        "SELECT \
            MAX(c.next_tx_id, COALESCE((SELECT MAX(tx_id) FROM events), 2) + 1), \
            MAX(c.next_position, COALESCE((SELECT MAX(global_position) FROM events), 0) + 1) \
         FROM dcb_counters c WHERE c.id = 1",
    )
    .fetch_one(&mut **tx)
    .await
    .map_err(map_sqlite_error)?;

    let batch_len = i64::try_from(events.len())
        .map_err(|_| DcbError::Database("event batch is larger than SQLite INTEGER".into()))?;
    sqlx::query("UPDATE dcb_counters SET next_tx_id = ?, next_position = ? WHERE id = 1")
        .bind(tx_id + 1)
        .bind(pos + batch_len)
        .execute(&mut **tx)
        .await
        .map_err(map_sqlite_error)?;

    let occurred_at = truncate_to_micros(Utc::now());
    let mut stored = Vec::with_capacity(events.len());

    for ev in events {
        let dedup_tags: Vec<String> = ev
            .tags
            .iter()
            .cloned()
            .collect::<BTreeSet<_>>()
            .into_iter()
            .collect();
        let event_id = Uuid::new_v4();
        let data_text = serde_json::to_string(&ev.data)?;
        let metadata_text = match &ev.metadata {
            Some(v) => Some(serde_json::to_string(v)?),
            None => None,
        };
        let tags_json = serde_json::to_string(&dedup_tags)?;

        sqlx::query(
            "INSERT INTO events \
             (global_position, event_id, type, data, metadata, occurred_at, tags, tx_id) \
             VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        )
        .bind(pos)
        .bind(event_id)
        .bind(&ev.event_type)
        .bind(&data_text)
        .bind(metadata_text.as_deref())
        .bind(occurred_at)
        .bind(&tags_json)
        .bind(tx_id)
        .execute(&mut **tx)
        .await
        .map_err(map_sqlite_error)?;

        for tag in &dedup_tags {
            sqlx::query("INSERT INTO event_tags (tag, global_position, tx_id) VALUES (?, ?, ?)")
                .bind(tag)
                .bind(pos)
                .bind(tx_id)
                .execute(&mut **tx)
                .await
                .map_err(map_sqlite_error)?;
        }

        stored.push(StoredEvent {
            global_position: pos,
            event_id,
            event_type: ev.event_type.clone(),
            data: ev.data.clone(),
            metadata: ev.metadata.clone(),
            occurred_at,
            tags: dedup_tags,
            tx_id: tx_id.to_string(),
        });
        pos += 1;
    }

    Ok(stored)
}

async fn conflict_actual(
    tx: &mut Transaction<'_, Sqlite>,
    cond: &AppendCondition,
) -> Result<Option<StreamCursor>, DcbError> {
    let mut qb = QueryBuilder::<Sqlite>::new("SELECT EXISTS(SELECT 1 FROM events e WHERE ");
    push_match_predicate(&mut qb, &cond.fail_if_events_match)?;
    if let Some(after) = &cond.after {
        qb.push(" AND (e.tx_id, e.global_position) > (");
        qb.push_bind(parse_cursor_tx_id(&after.tx_id)?);
        qb.push(", ");
        qb.push_bind(after.global_position);
        qb.push(")");
    }
    qb.push(")");

    let exists: i64 = qb
        .build_query_scalar()
        .fetch_one(&mut **tx)
        .await
        .map_err(map_sqlite_error)?;
    if exists == 0 {
        return Ok(None);
    }

    let mut tail =
        QueryBuilder::<Sqlite>::new(format!("SELECT {EVENT_COLUMNS} FROM events e WHERE "));
    push_match_predicate(&mut tail, &cond.fail_if_events_match)?;
    tail.push(" ORDER BY e.tx_id DESC, e.global_position DESC LIMIT 1");

    let row: Option<SqliteRow> = tail
        .build()
        .fetch_optional(&mut **tx)
        .await
        .map_err(map_sqlite_error)?;

    match row {
        Some(row) => Ok(Some(decode_stored_event(&row)?.cursor())),
        None => Ok(Some(StreamCursor::origin())),
    }
}

async fn fetch_events(
    tx: &mut Transaction<'_, Sqlite>,
    query: &Query,
    after: Option<&StreamCursor>,
    limit: Option<usize>,
) -> Result<Vec<StoredEvent>, DcbError> {
    let mut qb =
        QueryBuilder::<Sqlite>::new(format!("SELECT {EVENT_COLUMNS} FROM events e WHERE "));
    push_match_predicate(&mut qb, query)?;
    if let Some(after) = after {
        qb.push(" AND (e.tx_id, e.global_position) > (");
        qb.push_bind(parse_cursor_tx_id(&after.tx_id)?);
        qb.push(", ");
        qb.push_bind(after.global_position);
        qb.push(")");
    }
    qb.push(" ORDER BY e.tx_id ASC, e.global_position ASC");
    if let Some(n) = limit {
        let n = i64::try_from(n.max(1)).unwrap_or(i64::MAX);
        qb.push(" LIMIT ");
        qb.push_bind(n);
    }

    let rows = qb
        .build()
        .fetch_all(&mut **tx)
        .await
        .map_err(map_sqlite_error)?;
    rows.iter().map(decode_stored_event).collect()
}

fn push_match_predicate(qb: &mut QueryBuilder<'_, Sqlite>, query: &Query) -> Result<(), DcbError> {
    qb.push("(");
    for (i, item) in query.items.iter().enumerate() {
        if i > 0 {
            qb.push(" OR ");
        }
        push_item_predicate(qb, item)?;
    }
    qb.push(")");
    Ok(())
}

fn push_item_predicate(
    qb: &mut QueryBuilder<'_, Sqlite>,
    item: &QueryItem,
) -> Result<(), DcbError> {
    if item.types.is_empty() && item.tags.is_empty() {
        qb.push("TRUE");
        return Ok(());
    }

    qb.push("(");
    let mut first = true;
    if !item.types.is_empty() {
        let types_json = serde_json::to_string(&item.types)?;
        qb.push("e.type IN (SELECT value FROM json_each(");
        qb.push_bind(types_json);
        qb.push("))");
        first = false;
    }
    for tag in &item.tags {
        if !first {
            qb.push(" AND ");
        }
        qb.push(
            "EXISTS (SELECT 1 FROM event_tags et \
             WHERE et.global_position = e.global_position AND et.tag = ",
        );
        qb.push_bind(tag.clone());
        qb.push(")");
        first = false;
    }
    qb.push(")");
    Ok(())
}

fn decode_stored_event(row: &SqliteRow) -> Result<StoredEvent, DcbError> {
    let global_position: i64 = row.try_get("global_position").map_err(map_sqlite_error)?;
    let event_id: Uuid = row.try_get("event_id").map_err(map_sqlite_error)?;
    let event_type: String = row.try_get("type").map_err(map_sqlite_error)?;
    let data_raw: String = row.try_get("data").map_err(map_sqlite_error)?;
    let metadata_raw: Option<String> = row.try_get("metadata").map_err(map_sqlite_error)?;
    let occurred_at: DateTime<Utc> = row.try_get("occurred_at").map_err(map_sqlite_error)?;
    let tags_raw: String = row.try_get("tags").map_err(map_sqlite_error)?;
    let tx_id: i64 = row.try_get("tx_id").map_err(map_sqlite_error)?;

    let data: Value = serde_json::from_str(&data_raw)?;
    let metadata = metadata_raw.map(|s| serde_json::from_str(&s)).transpose()?;
    let tags: Vec<String> = serde_json::from_str(&tags_raw)?;

    Ok(StoredEvent {
        global_position,
        event_id,
        event_type,
        data,
        metadata,
        occurred_at,
        tags,
        tx_id: tx_id.to_string(),
    })
}

fn reject_oversize_event_type(event_type: &str) -> Result<(), DcbError> {
    if event_type.chars().count() > MAX_EVENT_TYPE_CHARS {
        return Err(DcbError::InvalidTag(format!(
            "event type must be at most {MAX_EVENT_TYPE_CHARS} characters"
        )));
    }
    Ok(())
}

/// Parse a cursor `tx_id` as PostgreSQL `xid8` would (unsigned 64-bit).
/// Values that do not fit SQLite `INTEGER` are rejected rather than wrapping.
fn parse_cursor_tx_id(s: &str) -> Result<i64, DcbError> {
    let n = s.parse::<u64>().map_err(|_| {
        DcbError::Database(format!(
            "invalid cursor tx_id '{s}': expected unsigned 64-bit integer"
        ))
    })?;
    i64::try_from(n).map_err(|_| {
        DcbError::Database(format!(
            "invalid cursor tx_id '{s}': exceeds SQLite INTEGER range"
        ))
    })
}

fn truncate_to_micros(dt: DateTime<Utc>) -> DateTime<Utc> {
    DateTime::from_timestamp_micros(dt.timestamp_micros()).unwrap_or(dt)
}

pub(crate) fn map_sqlite_error(err: sqlx::Error) -> DcbError {
    if let sqlx::Error::Database(ref db_err) = err
        && let Some(code) = db_err.code()
        && let Ok(code_num) = code.parse::<i64>()
    {
        // SQLITE_BUSY_SNAPSHOT (517) before the generic busy/locked primary codes.
        if code_num == 517 {
            return DcbError::SerializationFailure(db_err.message().to_string());
        }
        let primary = code_num & 0xFF;
        if primary == 5 || primary == 6 {
            return DcbError::LockTimeout(db_err.message().to_string());
        }
    }
    DcbError::Database(err.to_string())
}
