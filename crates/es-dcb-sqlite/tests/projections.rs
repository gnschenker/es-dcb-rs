#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_sqlite::{
    BoxFuture, DcbError, DcbStore, NewEvent, Projection, ProjectionConfig, ProjectionManager,
    Query, QueryItem, SqliteEventStore, StoredEvent,
};
use serde_json::json;
use sqlx::{Sqlite, SqlitePool, Transaction};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::{Duration, Instant};
use uuid::Uuid;

struct CounterProjection {
    name: String,
    tag: String,
}

impl Projection for CounterProjection {
    fn name(&self) -> &str {
        &self.name
    }

    fn query(&self) -> Query {
        Query::item(QueryItem::all().with_tags([&self.tag]))
    }

    fn setup<'a>(&'a self, pool: &'a SqlitePool) -> BoxFuture<'a, Result<(), DcbError>> {
        Box::pin(async move {
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS test_proj_counts (\
                     tag TEXT PRIMARY KEY, \
                     total INTEGER NOT NULL DEFAULT 0\
                 )",
            )
            .execute(pool)
            .await
            .map_err(|e| DcbError::Database(e.to_string()))?;
            Ok(())
        })
    }

    fn handle<'a>(
        &'a self,
        _event: &'a StoredEvent,
        tx: &'a mut Transaction<'_, Sqlite>,
    ) -> BoxFuture<'a, Result<(), DcbError>> {
        let tag = self.tag.clone();
        Box::pin(async move {
            sqlx::query(
                "INSERT INTO test_proj_counts (tag, total) VALUES (?, 1) \
                 ON CONFLICT (tag) DO UPDATE SET total = test_proj_counts.total + 1",
            )
            .bind(tag)
            .execute(&mut **tx)
            .await
            .map_err(|e| DcbError::Database(e.to_string()))?;
            Ok(())
        })
    }
}

struct FlakyProjection {
    inner: CounterProjection,
    fails_left: Arc<AtomicU32>,
}

impl Projection for FlakyProjection {
    fn name(&self) -> &str {
        self.inner.name()
    }

    fn query(&self) -> Query {
        self.inner.query()
    }

    fn setup<'a>(&'a self, pool: &'a SqlitePool) -> BoxFuture<'a, Result<(), DcbError>> {
        self.inner.setup(pool)
    }

    fn handle<'a>(
        &'a self,
        event: &'a StoredEvent,
        tx: &'a mut Transaction<'_, Sqlite>,
    ) -> BoxFuture<'a, Result<(), DcbError>> {
        if self.fails_left.swap(0, Ordering::SeqCst) > 0 {
            return Box::pin(async {
                Err(DcbError::Database(
                    "forced handler failure before checkpoint".into(),
                ))
            });
        }
        self.inner.handle(event, tx)
    }
}

async fn fresh_file() -> (SqliteEventStore, PathBuf) {
    let path = std::env::temp_dir().join(format!("es-dcb-proj-{}.sqlite", Uuid::new_v4()));
    let store = SqliteEventStore::connect(&path)
        .await
        .expect("open file sqlite");
    store.initialize_schema().await.expect("init schema");
    (store, path)
}

async fn count_for(pool: &SqlitePool, tag: &str) -> i64 {
    sqlx::query_scalar("SELECT COALESCE((SELECT total FROM test_proj_counts WHERE tag = ?), 0)")
        .bind(tag)
        .fetch_one(pool)
        .await
        .unwrap()
}

/// Catch-up + live in-process notify. `poll_interval` is 30s so a 3s wait
/// succeeding after a standalone append proves notify, not the timer.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn projection_manager_catches_up_and_receives_live_notifications() {
    let (store, _path) = fresh_file().await;
    let tag = es_dcb_conformance::unique_tag("proj");
    let proj_name = format!("counter-{tag}");

    let hist: Vec<NewEvent> = (0..3)
        .map(|i| NewEvent::new("Tick", json!({"i": i}), [&tag]))
        .collect();
    let hist_stored = store.append(&hist, None).await.unwrap();

    let mut manager = ProjectionManager::new(
        store.clone(),
        ProjectionConfig {
            batch_size: 2,
            poll_interval: Duration::from_secs(30),
            ..ProjectionConfig::default()
        },
    );
    manager.register(CounterProjection {
        name: proj_name.clone(),
        tag: tag.clone(),
    });
    manager.initialize().await.unwrap();
    manager.start();
    manager
        .wait_until_live(Duration::from_secs(5))
        .await
        .unwrap();
    manager
        .wait_for_cursor(&proj_name, &hist_stored[2].cursor(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(count_for(store.pool(), &tag).await, 3);

    let started = Instant::now();
    let live = store
        .append(
            &[
                NewEvent::new("Tick", json!({"i": 3}), [&tag]),
                NewEvent::new("Tick", json!({"i": 4}), [&tag]),
            ],
            None,
        )
        .await
        .unwrap();
    manager
        .wait_for_cursor(&proj_name, &live[1].cursor(), Duration::from_secs(3))
        .await
        .unwrap();
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "live events should arrive via in-process notify, not the 30s poll ({:?})",
        started.elapsed()
    );
    assert_eq!(count_for(store.pool(), &tag).await, 5);

    let last_pos: i64 =
        sqlx::query_scalar("SELECT last_position FROM projection_checkpoints WHERE name = ?")
            .bind(&proj_name)
            .fetch_one(store.pool())
            .await
            .unwrap();
    assert_eq!(last_pos, live[1].global_position);

    manager.stop().await;
}

/// In-memory single-connection store must catch up and see live notifies without deadlock.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn in_memory_projection_does_not_deadlock() {
    let store = SqliteEventStore::in_memory().await.unwrap();
    store.initialize_schema().await.unwrap();
    let tag = es_dcb_conformance::unique_tag("mem");
    let proj_name = format!("counter-{tag}");

    store
        .append(&[NewEvent::new("Tick", json!({"i": 0}), [&tag])], None)
        .await
        .unwrap();

    let mut manager = ProjectionManager::new(
        store.clone(),
        ProjectionConfig {
            batch_size: 10,
            poll_interval: Duration::from_secs(30),
            ..ProjectionConfig::default()
        },
    );
    manager.register(CounterProjection {
        name: proj_name.clone(),
        tag: tag.clone(),
    });
    manager.initialize().await.unwrap();
    manager.start();
    tokio::time::timeout(
        Duration::from_secs(5),
        manager.wait_until_live(Duration::from_secs(4)),
    )
    .await
    .expect("in-memory projection deadlocked during catch-up")
    .unwrap();
    assert_eq!(count_for(store.pool(), &tag).await, 1);

    let live = store
        .append(&[NewEvent::new("Tick", json!({"i": 1}), [&tag])], None)
        .await
        .unwrap();
    tokio::time::timeout(
        Duration::from_secs(5),
        manager.wait_for_cursor(&proj_name, &live[0].cursor(), Duration::from_secs(4)),
    )
    .await
    .expect("in-memory projection deadlocked on live notify")
    .unwrap();
    assert_eq!(count_for(store.pool(), &tag).await, 2);
    manager.stop().await;
}

/// Writes from a second store (other process / other pool) are visible via polling.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn cross_process_appends_are_picked_up_by_polling() {
    let (store_a, path) = fresh_file().await;
    let store_b = SqliteEventStore::connect(&path).await.unwrap();

    let tag = es_dcb_conformance::unique_tag("xproc");
    let proj_name = format!("counter-{tag}");

    let mut manager = ProjectionManager::new(
        store_a.clone(),
        ProjectionConfig {
            batch_size: 10,
            poll_interval: Duration::from_millis(50),
            ..ProjectionConfig::default()
        },
    );
    manager.register(CounterProjection {
        name: proj_name.clone(),
        tag: tag.clone(),
    });
    manager.initialize().await.unwrap();
    manager.start();
    manager
        .wait_until_live(Duration::from_secs(5))
        .await
        .unwrap();

    let live = store_b
        .append(&[NewEvent::new("Tick", json!({"i": 0}), [&tag])], None)
        .await
        .unwrap();
    manager
        .wait_for_cursor(&proj_name, &live[0].cursor(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(count_for(store_a.pool(), &tag).await, 1);
    manager.stop().await;
}

/// `append_in_tx` does not notify; the manager must pick events up after commit via polling.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_in_tx_is_picked_up_by_polling_after_commit() {
    let (store, _path) = fresh_file().await;
    let tag = es_dcb_conformance::unique_tag("aitx");
    let proj_name = format!("counter-{tag}");

    let mut manager = ProjectionManager::new(
        store.clone(),
        ProjectionConfig {
            batch_size: 10,
            poll_interval: Duration::from_millis(50),
            ..ProjectionConfig::default()
        },
    );
    manager.register(CounterProjection {
        name: proj_name.clone(),
        tag: tag.clone(),
    });
    manager.initialize().await.unwrap();
    manager.start();
    manager
        .wait_until_live(Duration::from_secs(5))
        .await
        .unwrap();

    let mut tx = store.begin_immediate().await.unwrap();
    let stored = store
        .append_in_tx(
            &mut tx,
            &[NewEvent::new("Tick", json!({"i": 0}), [&tag])],
            None,
        )
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    assert_eq!(
        count_for(store.pool(), &tag).await,
        0,
        "uncommitted append_in_tx must not be projected"
    );
    tx.commit().await.unwrap();
    manager
        .wait_for_cursor(&proj_name, &stored[0].cursor(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(count_for(store.pool(), &tag).await, 1);
    manager.stop().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_resumes_from_checkpoint_without_double_counting() {
    let (store, path) = fresh_file().await;
    let tag = es_dcb_conformance::unique_tag("restart");
    let proj_name = format!("counter-{tag}");

    let first = store
        .append(&[NewEvent::new("Tick", json!({"i": 0}), [&tag])], None)
        .await
        .unwrap();

    let mut manager = ProjectionManager::new(
        store.clone(),
        ProjectionConfig {
            poll_interval: Duration::from_millis(50),
            ..ProjectionConfig::default()
        },
    );
    manager.register(CounterProjection {
        name: proj_name.clone(),
        tag: tag.clone(),
    });
    manager.initialize().await.unwrap();
    manager.start();
    manager
        .wait_for_cursor(&proj_name, &first[0].cursor(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(count_for(store.pool(), &tag).await, 1);
    manager.stop().await;

    let store2 = SqliteEventStore::connect(&path).await.unwrap();
    store2.initialize_schema().await.unwrap();
    let mut manager2 = ProjectionManager::new(
        store2.clone(),
        ProjectionConfig {
            poll_interval: Duration::from_millis(50),
            ..ProjectionConfig::default()
        },
    );
    manager2.register(CounterProjection {
        name: proj_name.clone(),
        tag: tag.clone(),
    });
    manager2.initialize().await.unwrap();
    manager2.start();
    manager2
        .wait_until_live(Duration::from_secs(5))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(150)).await;
    assert_eq!(
        count_for(store2.pool(), &tag).await,
        1,
        "restart must not replay checkpointed events"
    );

    let second = store2
        .append(&[NewEvent::new("Tick", json!({"i": 1}), [&tag])], None)
        .await
        .unwrap();
    manager2
        .wait_for_cursor(&proj_name, &second[0].cursor(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(count_for(store2.pool(), &tag).await, 2);
    manager2.stop().await;
}

/// Handler failure rolls back the checkpoint; retry then commits handler + checkpoint together.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn handler_failure_does_not_advance_checkpoint_until_retry_succeeds() {
    let (store, _path) = fresh_file().await;
    let tag = es_dcb_conformance::unique_tag("atomic");
    let proj_name = format!("flaky-{tag}");
    let stored = store
        .append(&[NewEvent::new("Tick", json!({"i": 0}), [&tag])], None)
        .await
        .unwrap();

    let mut manager = ProjectionManager::new(
        store.clone(),
        ProjectionConfig {
            poll_interval: Duration::from_millis(50),
            retry_delay: Duration::from_millis(20),
            max_retries: 5,
            ..ProjectionConfig::default()
        },
    );
    manager.register(FlakyProjection {
        inner: CounterProjection {
            name: proj_name.clone(),
            tag: tag.clone(),
        },
        fails_left: Arc::new(AtomicU32::new(1)),
    });
    manager.initialize().await.unwrap();
    manager.start();
    manager
        .wait_for_cursor(&proj_name, &stored[0].cursor(), Duration::from_secs(3))
        .await
        .unwrap();
    assert_eq!(count_for(store.pool(), &tag).await, 1);
    manager.stop().await;
}
