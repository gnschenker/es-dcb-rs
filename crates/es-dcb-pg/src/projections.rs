use crate::schema::apply_projection_schema;
use crate::store::PostgresEventStore;
use es_dcb_core::{DcbError, DcbStore, Query, StoredEvent, StreamCursor, StreamOptions};
use sqlx::postgres::PgListener;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, RwLock};
use std::time::{Duration, Instant};
use tokio::sync::{Notify, watch};
use tokio::task::JoinHandle;
use tracing::{debug, error, warn};

/// Boxed future alias used by the object-safe [`Projection`] trait.
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// Lifecycle state of a single projection loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProjectionStatus {
    Pending,
    CatchingUp,
    Live,
    Error,
    Stopped,
}

/// Runtime snapshot of a projection's status and last committed checkpoint cursor.
#[derive(Debug, Clone)]
pub struct ProjectionState {
    pub name: String,
    pub status: ProjectionStatus,
    pub last_cursor: StreamCursor,
    pub last_error: Option<String>,
}

/// Trait implemented by materialized read-model projections and event-driven automations.
pub trait Projection: Send + Sync + 'static {
    /// Unique projection identifier (primary key in `projection_checkpoints`).
    fn name(&self) -> &str;

    /// DCB query selecting the events this projection consumes.
    fn query(&self) -> Query;

    /// Idempotent schema setup for the projection's own tables (called during `initialize()`).
    fn setup<'a>(&'a self, _pool: &'a PgPool) -> BoxFuture<'a, Result<(), DcbError>> {
        Box::pin(async { Ok(()) })
    }

    /// Processes a single event inside the **same PostgreSQL transaction** as its checkpoint update.
    /// Handlers must be idempotent (`INSERT ... ON CONFLICT DO UPDATE`).
    fn handle<'a>(
        &'a self,
        event: &'a StoredEvent,
        tx: &'a mut Transaction<'_, Postgres>,
    ) -> BoxFuture<'a, Result<(), DcbError>>;
}

/// Configuration for [`ProjectionManager`].
#[derive(Debug, Clone)]
pub struct ProjectionConfig {
    pub batch_size: usize,
    pub poll_interval: Duration,
    pub max_retries: u32,
    pub retry_delay: Duration,
}

impl Default for ProjectionConfig {
    fn default() -> Self {
        Self {
            batch_size: 100,
            poll_interval: Duration::from_millis(500),
            max_retries: 5,
            retry_delay: Duration::from_millis(100),
        }
    }
}

/// Manages isolated, checkpointed, LISTEN/NOTIFY-driven projection loops with gap-free catch-up.
pub struct ProjectionManager {
    store: PostgresEventStore,
    config: ProjectionConfig,
    projections: Vec<Arc<dyn Projection>>,
    states: Arc<RwLock<HashMap<String, ProjectionState>>>,
    state_changed: Arc<Notify>,
    event_notify: Arc<Notify>,
    shutdown_tx: watch::Sender<bool>,
    tasks: Vec<JoinHandle<()>>,
}

impl std::fmt::Debug for ProjectionManager {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ProjectionManager")
            .field("projection_count", &self.projections.len())
            .field("config", &self.config)
            .finish()
    }
}

impl ProjectionManager {
    /// Creates a manager bound to `store`.
    #[must_use]
    pub fn new(store: PostgresEventStore, config: ProjectionConfig) -> Self {
        let (shutdown_tx, _) = watch::channel(false);
        Self {
            store,
            config,
            projections: Vec::new(),
            states: Arc::new(RwLock::new(HashMap::new())),
            state_changed: Arc::new(Notify::new()),
            event_notify: Arc::new(Notify::new()),
            shutdown_tx,
            tasks: Vec::new(),
        }
    }

    /// Registers a projection before calling [`Self::initialize`].
    pub fn register<P: Projection>(&mut self, projection: P) {
        let name = projection.name().to_string();
        if let Ok(mut map) = self.states.write() {
            map.insert(
                name.clone(),
                ProjectionState {
                    name,
                    status: ProjectionStatus::Pending,
                    last_cursor: StreamCursor::origin(),
                    last_error: None,
                },
            );
        }
        self.projections.push(Arc::new(projection));
    }

    /// Applies projection schema, initializes checkpoint rows, runs each projection's `setup()`,
    /// and starts the shared PostgreSQL `LISTEN es_events` connection before catch-up begins
    /// (gap-free guarantee).
    pub async fn initialize(&mut self) -> Result<(), DcbError> {
        let pool = self.store.pool();
        apply_projection_schema(pool).await?;

        for proj in &self.projections {
            proj.setup(pool).await?;
            sqlx::query(
                "INSERT INTO projection_checkpoints (name) VALUES ($1) ON CONFLICT (name) DO NOTHING",
            )
            .bind(proj.name())
            .execute(pool)
            .await
            .map_err(|e| DcbError::Projection {
                name: proj.name().to_string(),
                message: format!("init checkpoint failed: {e}"),
            })?;

            let row = sqlx::query(
                "SELECT last_tx_id::text AS last_tx_id, last_position \
                 FROM projection_checkpoints WHERE name = $1",
            )
            .bind(proj.name())
            .fetch_one(pool)
            .await
            .map_err(|e| DcbError::Projection {
                name: proj.name().to_string(),
                message: format!("load checkpoint failed: {e}"),
            })?;

            let last_tx_id: Option<String> = row.try_get("last_tx_id").unwrap_or(None);
            let last_position: Option<i64> = row.try_get("last_position").unwrap_or(None);
            let cursor = match (last_tx_id, last_position) {
                (Some(tx_id), Some(global_position)) => StreamCursor {
                    tx_id,
                    global_position,
                    read_xmin: None,
                },
                _ => StreamCursor::origin(),
            };

            if let Ok(mut map) = self.states.write()
                && let Some(st) = map.get_mut(proj.name())
            {
                st.last_cursor = cursor;
            }
        }

        // Start dedicated LISTEN client before projection loops begin catching up.
        let mut listener = PgListener::connect_with(pool)
            .await
            .map_err(|e| DcbError::Database(format!("PgListener connect failed: {e}")))?;
        listener
            .listen("es_events")
            .await
            .map_err(|e| DcbError::Database(format!("LISTEN es_events failed: {e}")))?;

        let event_notify = Arc::clone(&self.event_notify);
        let mut shutdown_rx = self.shutdown_tx.subscribe();
        let listen_task = tokio::spawn(async move {
            loop {
                tokio::select! {
                    _ = shutdown_rx.changed() => {
                        if *shutdown_rx.borrow() {
                            break;
                        }
                    }
                    res = listener.recv() => {
                        match res {
                            Ok(_) => event_notify.notify_waiters(),
                            Err(err) => {
                                warn!("PgListener error (sqlx will reconnect): {err}");
                                tokio::time::sleep(Duration::from_millis(250)).await;
                            }
                        }
                    }
                }
            }
        });
        self.tasks.push(listen_task);
        Ok(())
    }

    /// Spawns one isolated background loop per registered projection.
    pub fn start(&mut self) {
        for proj in &self.projections {
            let proj = Arc::clone(proj);
            let store = self.store.clone();
            let config = self.config.clone();
            let states = Arc::clone(&self.states);
            let state_changed = Arc::clone(&self.state_changed);
            let event_notify = Arc::clone(&self.event_notify);
            let shutdown_rx = self.shutdown_tx.subscribe();

            let handle = tokio::spawn(async move {
                run_projection_loop(
                    proj,
                    store,
                    config,
                    states,
                    state_changed,
                    event_notify,
                    shutdown_rx,
                )
                .await;
            });
            self.tasks.push(handle);
        }
    }

    /// Returns a snapshot of every projection's current status and cursor.
    #[must_use]
    pub fn states(&self) -> Vec<ProjectionState> {
        self.states
            .read()
            .map(|m| m.values().cloned().collect())
            .unwrap_or_default()
    }

    /// Waits until every registered projection reaches [`ProjectionStatus::Live`].
    pub async fn wait_until_live(&self, timeout: Duration) -> Result<(), DcbError> {
        let deadline = Instant::now() + timeout;
        loop {
            let mut all_live = true;
            if let Ok(map) = self.states.read() {
                for st in map.values() {
                    match st.status {
                        ProjectionStatus::Live => {}
                        ProjectionStatus::Error | ProjectionStatus::Stopped => {
                            return Err(DcbError::Projection {
                                name: st.name.clone(),
                                message: format!(
                                    "projection entered {:?}: {}",
                                    st.status,
                                    st.last_error.as_deref().unwrap_or("stopped")
                                ),
                            });
                        }
                        ProjectionStatus::Pending | ProjectionStatus::CatchingUp => {
                            all_live = false;
                        }
                    }
                }
            }
            if all_live {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(DcbError::Projection {
                    name: "*".to_string(),
                    message: format!(
                        "timed out after {timeout:?} waiting for projections to be live"
                    ),
                });
            }
            let _ = tokio::time::timeout(
                remaining.min(Duration::from_millis(50)),
                self.state_changed.notified(),
            )
            .await;
        }
    }

    /// Waits until projection `name` has checkpointed at or past `target` cursor.
    pub async fn wait_for_cursor(
        &self,
        name: &str,
        target: &StreamCursor,
        timeout: Duration,
    ) -> Result<(), DcbError> {
        let target_tx = target.tx_id.parse::<u64>().unwrap_or(0);
        let deadline = Instant::now() + timeout;
        loop {
            if let Ok(map) = self.states.read()
                && let Some(st) = map.get(name)
            {
                if matches!(
                    st.status,
                    ProjectionStatus::Error | ProjectionStatus::Stopped
                ) {
                    return Err(DcbError::Projection {
                        name: name.to_string(),
                        message: format!("projection is {:?}", st.status),
                    });
                }
                let cur_tx = st.last_cursor.tx_id.parse::<u64>().unwrap_or(0);
                if (cur_tx, st.last_cursor.global_position) >= (target_tx, target.global_position) {
                    return Ok(());
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(DcbError::Projection {
                    name: name.to_string(),
                    message: format!(
                        "timed out waiting for cursor ({}, {})",
                        target.tx_id, target.global_position
                    ),
                });
            }
            let _ = tokio::time::timeout(
                remaining.min(Duration::from_millis(25)),
                self.state_changed.notified(),
            )
            .await;
        }
    }

    /// Gracefully stops the listener and all projection loops.
    pub async fn stop(mut self) {
        let _ = self.shutdown_tx.send(true);
        self.event_notify.notify_waiters();
        for task in self.tasks.drain(..) {
            let _ = task.await;
        }
    }
}

async fn run_projection_loop(
    proj: Arc<dyn Projection>,
    store: PostgresEventStore,
    config: ProjectionConfig,
    states: Arc<RwLock<HashMap<String, ProjectionState>>>,
    state_changed: Arc<Notify>,
    event_notify: Arc<Notify>,
    mut shutdown_rx: watch::Receiver<bool>,
) {
    let name = proj.name().to_string();
    let query = proj.query();

    let mut cursor = states
        .read()
        .ok()
        .and_then(|m| m.get(&name).map(|s| s.last_cursor.clone()))
        .unwrap_or_else(StreamCursor::origin);

    set_status(
        &states,
        &state_changed,
        &name,
        ProjectionStatus::CatchingUp,
        None,
    );

    // Phase 1: Catch up until drained.
    if let Err(err) = drain_events(
        &proj,
        &store,
        &query,
        &mut cursor,
        &config,
        &states,
        &state_changed,
        &shutdown_rx,
    )
    .await
    {
        error!(projection = %name, error = %err, "projection failed during catch-up");
        set_status(
            &states,
            &state_changed,
            &name,
            ProjectionStatus::Error,
            Some(err.to_string()),
        );
        return;
    }

    if *shutdown_rx.borrow() {
        set_status(
            &states,
            &state_changed,
            &name,
            ProjectionStatus::Stopped,
            None,
        );
        return;
    }

    set_status(&states, &state_changed, &name, ProjectionStatus::Live, None);
    debug!(projection = %name, "projection is live");

    // Phase 2: Live LISTEN/NOTIFY + fallback poll loop.
    loop {
        if *shutdown_rx.borrow() {
            set_status(
                &states,
                &state_changed,
                &name,
                ProjectionStatus::Stopped,
                None,
            );
            return;
        }

        let notified = event_notify.notified();
        tokio::select! {
            _ = shutdown_rx.changed() => {
                if *shutdown_rx.borrow() {
                    set_status(&states, &state_changed, &name, ProjectionStatus::Stopped, None);
                    return;
                }
            }
            _ = notified => {}
            _ = tokio::time::sleep(config.poll_interval) => {}
        }

        if let Err(err) = drain_events(
            &proj,
            &store,
            &query,
            &mut cursor,
            &config,
            &states,
            &state_changed,
            &shutdown_rx,
        )
        .await
        {
            error!(projection = %name, error = %err, "projection failed in live loop");
            set_status(
                &states,
                &state_changed,
                &name,
                ProjectionStatus::Error,
                Some(err.to_string()),
            );
            return;
        }
    }
}

#[allow(clippy::too_many_arguments)]
async fn drain_events(
    proj: &Arc<dyn Projection>,
    store: &PostgresEventStore,
    query: &Query,
    cursor: &mut StreamCursor,
    config: &ProjectionConfig,
    states: &Arc<RwLock<HashMap<String, ProjectionState>>>,
    state_changed: &Arc<Notify>,
    shutdown_rx: &watch::Receiver<bool>,
) -> Result<(), DcbError> {
    let name = proj.name();
    loop {
        if *shutdown_rx.borrow() {
            return Ok(());
        }
        let batch = store
            .read_batch(
                query,
                &StreamOptions {
                    after_cursor: cursor.clone(),
                    batch_size: config.batch_size,
                },
            )
            .await?;

        let batch_len = batch.len();
        for event in &batch {
            if *shutdown_rx.borrow() {
                return Ok(());
            }
            process_event_with_retry(proj, event, store.pool(), config).await?;
            *cursor = event.cursor();
            if let Ok(mut map) = states.write()
                && let Some(st) = map.get_mut(name)
            {
                st.last_cursor = cursor.clone();
            }
            state_changed.notify_waiters();
        }

        if batch_len < config.batch_size {
            return Ok(());
        }
    }
}

async fn process_event_with_retry(
    proj: &Arc<dyn Projection>,
    event: &StoredEvent,
    pool: &PgPool,
    config: &ProjectionConfig,
) -> Result<(), DcbError> {
    let mut attempt = 0u32;
    loop {
        match process_event_atomic(proj, event, pool).await {
            Ok(()) => return Ok(()),
            Err(err) => {
                attempt += 1;
                if attempt > config.max_retries {
                    return Err(err);
                }
                let delay = config.retry_delay.saturating_mul(attempt);
                tokio::time::sleep(delay).await;
            }
        }
    }
}

async fn process_event_atomic(
    proj: &Arc<dyn Projection>,
    event: &StoredEvent,
    pool: &PgPool,
) -> Result<(), DcbError> {
    let mut tx = pool.begin().await.map_err(|e| DcbError::Projection {
        name: proj.name().to_string(),
        message: format!("BEGIN failed: {e}"),
    })?;

    proj.handle(event, &mut tx).await?;

    sqlx::query(
        "UPDATE projection_checkpoints \
         SET last_tx_id = $1::xid8, last_position = $2, updated_at = NOW() \
         WHERE name = $3",
    )
    .bind(&event.tx_id)
    .bind(event.global_position)
    .bind(proj.name())
    .execute(&mut *tx)
    .await
    .map_err(|e| DcbError::Projection {
        name: proj.name().to_string(),
        message: format!("checkpoint update failed: {e}"),
    })?;

    tx.commit().await.map_err(|e| DcbError::Projection {
        name: proj.name().to_string(),
        message: format!("COMMIT failed: {e}"),
    })?;

    Ok(())
}

fn set_status(
    states: &Arc<RwLock<HashMap<String, ProjectionState>>>,
    state_changed: &Arc<Notify>,
    name: &str,
    status: ProjectionStatus,
    error: Option<String>,
) {
    if let Ok(mut map) = states.write()
        && let Some(st) = map.get_mut(name)
    {
        st.status = status;
        st.last_error = error;
    }
    state_changed.notify_waiters();
}
