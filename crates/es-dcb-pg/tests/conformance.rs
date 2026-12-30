#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_pg::{
    AppendCondition, BoxFuture, DcbError, DcbStore, NewEvent, PostgresEventStore, Projection,
    ProjectionConfig, ProjectionManager, Query, QueryItem, StoredEvent, StreamCursor,
    StreamOptions,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::time::Duration;

fn test_db_url() -> String {
    std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:5433/es_dcb_test".to_string())
}

async fn fresh_store() -> PostgresEventStore {
    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&test_db_url())
        .await
        .expect("connect to test postgres");

    let store = PostgresEventStore::new(pool);
    store.initialize_schema().await.expect("init schema");
    store
        .initialize_projection_schema()
        .await
        .expect("init projection schema");
    store
}

fn unique_tag(prefix: &str) -> String {
    format!("{prefix}:{}", uuid::Uuid::new_v4())
}

#[tokio::test]
async fn schema_initialization_is_idempotent_and_basic_load_append_works() {
    let store = fresh_store().await;
    store.initialize_schema().await.unwrap();
    es_dcb_conformance::schema_initialization_is_idempotent_and_basic_load_append_works(&store)
        .await;
}

#[tokio::test]
async fn validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor() {
    es_dcb_conformance::validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor(
        &fresh_store().await,
    )
    .await;
}

#[tokio::test]
async fn high_contention_eight_way_race_has_exact_single_winner_per_round() {
    es_dcb_conformance::high_contention_eight_way_race_has_exact_single_winner_per_round(
        fresh_store().await,
    )
    .await;
}

#[tokio::test]
async fn late_commit_hole_is_detected_by_read_xmin() {
    let store = fresh_store().await;
    let tag = unique_tag("hole");
    let q = Query::tags([&tag]);

    // Seed one committed event so after_pos > 0.
    store
        .append(&[NewEvent::new("Init", json!({}), [&tag])], None)
        .await
        .unwrap();

    // Open an uncommitted transaction that allocates a lower global_position.
    let mut tx_late = store.pool().begin().await.unwrap();
    let late_pos: i64 = sqlx::query_scalar(
        "INSERT INTO events (type, data, tags) VALUES ('LateEvent', '{}'::jsonb, $1) RETURNING global_position",
    )
    .bind(vec![tag.clone()])
    .fetch_one(&mut *tx_late)
    .await
    .unwrap();

    // Commit another event AFTER tx_late's sequence value, so its global_position > late_pos.
    let newer = store
        .append(&[NewEvent::new("NewerEvent", json!({}), [&tag])], None)
        .await
        .unwrap();
    assert!(newer[0].global_position > late_pos);

    // Load while tx_late is STILL uncommitted: load() only sees Init (tx_id < xmin) because
    // tx_late holds pg_snapshot_xmin back. Wait: newer's tx_id > tx_late's tx_id, so load()
    // sees Init with read_xmin == tx_late's tx_id!
    let loaded = store.load(&q).await.unwrap();
    assert_eq!(loaded.events.len(), 1);
    assert_eq!(loaded.events[0].event_type, "Init");

    // Now commit tx_late!
    tx_late.commit().await.unwrap();

    // Conditional append using the stale cursor MUST fail because late/newer events committed!
    let err = store
        .append(
            &[NewEvent::new("AfterHole", json!({}), [&tag])],
            Some(&AppendCondition::after(q.clone(), loaded.position)),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DcbError::Concurrency { .. }));
}

#[tokio::test]
async fn append_in_tx_is_atomic_with_side_table_vault_writes() {
    let store = fresh_store().await;
    let pool = store.pool();

    sqlx::query(
        "CREATE TABLE IF NOT EXISTS test_vault (ref UUID PRIMARY KEY, secret TEXT NOT NULL)",
    )
    .execute(pool)
    .await
    .unwrap();

    let tag = unique_tag("vault");
    let q = Query::tags([&tag]);
    let loaded = store.load(&q).await.unwrap();

    // 1. Happy path: vault write + dcb_append commit together.
    let ref_ok = uuid::Uuid::new_v4();
    let mut tx = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO test_vault (ref, secret) VALUES ($1, $2)")
        .bind(ref_ok)
        .bind("alice@example.com")
        .execute(&mut *tx)
        .await
        .unwrap();

    let stored = store
        .append_in_tx(
            &mut tx,
            &[NewEvent::new(
                "UserRegistered",
                json!({"emailRef": ref_ok}),
                [&tag],
            )],
            Some(&AppendCondition::after(q.clone(), loaded.position.clone())),
        )
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(stored.len(), 1);

    let count_ok: i64 = sqlx::query_scalar("SELECT count(*) FROM test_vault WHERE ref = $1")
        .bind(ref_ok)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(count_ok, 1);

    // 2. Conflict path: reuse stale cursor -> dcb_append fails -> vault insert rolls back!
    let ref_fail = uuid::Uuid::new_v4();
    let mut tx2 = pool.begin().await.unwrap();
    sqlx::query("INSERT INTO test_vault (ref, secret) VALUES ($1, $2)")
        .bind(ref_fail)
        .bind("bob@example.com")
        .execute(&mut *tx2)
        .await
        .unwrap();

    let err = store
        .append_in_tx(
            &mut tx2,
            &[NewEvent::new(
                "UserRegistered",
                json!({"emailRef": ref_fail}),
                [&tag],
            )],
            Some(&AppendCondition::after(q.clone(), loaded.position)),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DcbError::Concurrency { .. }));
    tx2.rollback().await.unwrap();

    let count_fail: i64 = sqlx::query_scalar("SELECT count(*) FROM test_vault WHERE ref = $1")
        .bind(ref_fail)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(
        count_fail, 0,
        "vault row must roll back atomically on DCB conflict"
    );
}

#[tokio::test]
async fn load_after_min_tx_waits_for_own_write_visibility() {
    let store = fresh_store().await;
    let tag = unique_tag("row");
    let q = Query::tags([&tag]);

    // Hold an older transaction open briefly so pg_snapshot_xmin lags behind our write.
    let mut blocker = store.pool().begin().await.unwrap();
    let _: String = sqlx::query_scalar("SELECT pg_current_xact_id()::text")
        .fetch_one(&mut *blocker)
        .await
        .unwrap();

    let stored = store
        .append(&[NewEvent::new("Created", json!({"v": 1}), [&tag])], None)
        .await
        .unwrap();
    let my_tx = stored[0].tx_id.clone();

    // Release blocker after 40ms in the background.
    tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(40)).await;
        let _ = blocker.rollback().await;
    });

    let loaded = store.load_after_min_tx(&q, &my_tx).await.unwrap();
    assert_eq!(loaded.events.len(), 1);
    assert_eq!(loaded.events[0].event_id, stored[0].event_id);
}

#[tokio::test]
async fn execute_command_retries_and_succeeds_under_contention() {
    es_dcb_conformance::execute_command_retries_and_succeeds_under_contention(fresh_store().await)
        .await;
}

#[tokio::test]
async fn read_batch_pages_events_in_commit_order() {
    es_dcb_conformance::read_batch_pages_events_in_commit_order(&fresh_store().await).await;
}

#[tokio::test]
async fn query_matches_or_items_and_all_required_tags() {
    es_dcb_conformance::query_matches_or_items_and_all_required_tags(&fresh_store().await).await;
}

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

    fn setup<'a>(&'a self, pool: &'a PgPool) -> BoxFuture<'a, Result<(), DcbError>> {
        Box::pin(async move {
            sqlx::query(
                "CREATE TABLE IF NOT EXISTS test_proj_counts (\
                     tag TEXT PRIMARY KEY, \
                     total BIGINT NOT NULL DEFAULT 0\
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
        tx: &'a mut Transaction<'_, Postgres>,
    ) -> BoxFuture<'a, Result<(), DcbError>> {
        let tag = self.tag.clone();
        Box::pin(async move {
            sqlx::query(
                "INSERT INTO test_proj_counts (tag, total) VALUES ($1, 1) \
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

#[tokio::test]
async fn projection_manager_catches_up_and_receives_live_notifications() {
    let store = fresh_store().await;
    let tag = unique_tag("proj");
    let proj_name = format!("counter-{tag}");

    // Append 3 historical events before starting the projection.
    let hist: Vec<NewEvent> = (0..3)
        .map(|i| NewEvent::new("Tick", json!({"i": i}), [&tag]))
        .collect();
    let hist_stored = store.append(&hist, None).await.unwrap();

    let mut manager = ProjectionManager::new(
        store.clone(),
        ProjectionConfig {
            batch_size: 2,
            poll_interval: Duration::from_millis(200),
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

    // Verify catch-up processed all 3 historical events.
    let count1: i64 = sqlx::query_scalar("SELECT total FROM test_proj_counts WHERE tag = $1")
        .bind(&tag)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(count1, 3);

    // Append 2 live events -> LISTEN/NOTIFY should wake the projection immediately (well below 10s poll).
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

    let count2: i64 = sqlx::query_scalar("SELECT total FROM test_proj_counts WHERE tag = $1")
        .bind(&tag)
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(count2, 5);

    // Verify checkpoint table matches.
    let cp = sqlx::query("SELECT last_position FROM projection_checkpoints WHERE name = $1")
        .bind(&proj_name)
        .fetch_one(store.pool())
        .await
        .unwrap();
    let last_pos: i64 = cp.get("last_position");
    assert_eq!(last_pos, live[1].global_position);

    manager.stop().await;

    // Verify keyset streaming API directly as well.
    let mut cursor = StreamCursor::origin();
    let mut streamed = 0usize;
    loop {
        let batch = store
            .read_batch(
                &Query::tags([&tag]),
                &StreamOptions {
                    after_cursor: cursor.clone(),
                    batch_size: 2,
                },
            )
            .await
            .unwrap();
        if batch.is_empty() {
            break;
        }
        streamed += batch.len();
        cursor = batch.last().unwrap().cursor();
    }
    assert_eq!(streamed, 5);
}
