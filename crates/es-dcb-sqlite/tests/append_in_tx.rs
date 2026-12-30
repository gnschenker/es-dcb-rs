#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_sqlite::{
    AppendCondition, DcbError, DcbStore, NewEvent, Query, SqliteEventStore, SqliteEventStoreConfig,
    StreamCursor,
};
use serde_json::json;
use std::time::{Duration, Instant};
use uuid::Uuid;

async fn fresh_file_store() -> SqliteEventStore {
    let path = std::env::temp_dir().join(format!("es-dcb-aitx-{}.sqlite", Uuid::new_v4()));
    let store = SqliteEventStore::connect(&path)
        .await
        .expect("open file sqlite");
    store.initialize_schema().await.expect("init schema");
    store
}

/// Vault write + DCB append commit together; a DCB conflict rolls the savepoint
/// back but leaves the caller's vault insert until the caller rolls back.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn append_in_tx_is_atomic_with_side_table_vault_writes() {
    let store = fresh_file_store().await;
    let pool = store.pool();

    sqlx::query(
        "CREATE TABLE IF NOT EXISTS test_vault (ref BLOB PRIMARY KEY, secret TEXT NOT NULL)",
    )
    .execute(pool)
    .await
    .unwrap();

    let tag = es_dcb_conformance::unique_tag("vault");
    let q = Query::tags([&tag]);
    let loaded = store.load(&q).await.unwrap();

    let ref_ok = Uuid::new_v4();
    let mut tx = store.begin_immediate().await.unwrap();
    sqlx::query("INSERT INTO test_vault (ref, secret) VALUES (?, ?)")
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

    let count_ok: i64 = sqlx::query_scalar("SELECT count(*) FROM test_vault WHERE ref = ?")
        .bind(ref_ok)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(count_ok, 1);

    let ref_fail = Uuid::new_v4();
    let mut tx2 = store.begin_immediate().await.unwrap();
    sqlx::query("INSERT INTO test_vault (ref, secret) VALUES (?, ?)")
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
    assert!(
        matches!(err, DcbError::Concurrency { .. }),
        "expected Concurrency, got {err}"
    );

    // Savepoint rolled back the event insert; the vault row is still in this tx
    // (Postgres would have aborted the whole transaction). Caller must roll back.
    let in_tx: i64 = sqlx::query_scalar("SELECT count(*) FROM test_vault WHERE ref = ?")
        .bind(ref_fail)
        .fetch_one(&mut *tx2)
        .await
        .unwrap();
    assert_eq!(in_tx, 1, "savepoint must leave caller writes in place");

    let events_in_tx: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE type = ?")
        .bind("UserRegistered")
        .fetch_one(&mut *tx2)
        .await
        .unwrap();
    assert_eq!(events_in_tx, 1, "only the committed first event is visible");

    tx2.rollback().await.unwrap();

    let count_fail: i64 = sqlx::query_scalar("SELECT count(*) FROM test_vault WHERE ref = ?")
        .bind(ref_fail)
        .fetch_one(pool)
        .await
        .unwrap();
    assert_eq!(
        count_fail, 0,
        "vault row must disappear after caller rollback"
    );
}

/// Readers must not see uncommitted `append_in_tx` events; other writers wait
/// for the write lock. Repeated to catch timing flakes. File DB, several conns.
#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn readers_dont_see_uncommitted_events_and_other_writers_wait() {
    for trial in 0..5 {
        readers_and_waiters_once(trial).await;
    }
}

async fn readers_and_waiters_once(trial: u32) {
    let store = fresh_file_store().await;
    let tag = es_dcb_conformance::unique_tag("uncommitted");
    let q = Query::tags([&tag]);

    let mut tx = store.begin_immediate().await.unwrap();
    let stored = store
        .append_in_tx(
            &mut tx,
            &[NewEvent::new("Held", json!({"trial": trial}), [&tag])],
            None,
        )
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);

    let reader = store.clone();
    let q_read = q.clone();
    let loaded = reader.load(&q_read).await.unwrap();
    assert!(
        loaded.events.is_empty(),
        "trial {trial}: reader must not see uncommitted events"
    );

    let writer = store.clone();
    let tag_w = tag.clone();
    let started = Instant::now();
    let handle = tokio::spawn(async move {
        writer
            .append(
                &[NewEvent::new("Waited", json!({"trial": trial}), [tag_w])],
                None,
            )
            .await
    });

    tokio::time::sleep(Duration::from_millis(80)).await;
    assert!(
        !handle.is_finished(),
        "trial {trial}: other writer must still be waiting on BEGIN IMMEDIATE"
    );

    tx.commit().await.unwrap();
    let waited = handle.await.unwrap().expect("waiting writer must succeed");
    assert_eq!(waited.len(), 1);
    assert!(
        started.elapsed() >= Duration::from_millis(50),
        "trial {trial}: waiter returned too quickly ({:?})",
        started.elapsed()
    );

    let visible = store.load_after_min_tx(&q, &waited[0].tx_id).await.unwrap();
    assert_eq!(
        visible.events.len(),
        2,
        "trial {trial}: both events visible"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_append_in_tx_calls_get_distinct_synthetic_tx_ids() {
    let store = fresh_file_store().await;
    let tag = es_dcb_conformance::unique_tag("two");
    let mut tx = store.begin_immediate().await.unwrap();
    let a = store
        .append_in_tx(&mut tx, &[NewEvent::new("A", json!({}), [&tag])], None)
        .await
        .unwrap();
    let b = store
        .append_in_tx(&mut tx, &[NewEvent::new("B", json!({}), [&tag])], None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_ne!(a[0].tx_id, b[0].tx_id);
    assert!(a[0].global_position < b[0].global_position);
}

/// Held `BEGIN IMMEDIATE` must surface as `LockTimeout` after `busy_timeout`.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn held_write_lock_maps_sqlite_busy_to_lock_timeout() {
    for trial in 0..3 {
        let path =
            std::env::temp_dir().join(format!("es-dcb-busy-{trial}-{}.sqlite", Uuid::new_v4()));
        let store = SqliteEventStore::connect_with_config(
            &path,
            SqliteEventStoreConfig {
                busy_timeout: Duration::from_millis(200),
                max_connections: 8,
            },
        )
        .await
        .unwrap();
        store.initialize_schema().await.unwrap();

        let mut holder = store.begin_immediate().await.unwrap();
        sqlx::query("UPDATE dcb_counters SET next_tx_id = next_tx_id WHERE id = 1")
            .execute(&mut *holder)
            .await
            .unwrap();

        let writer = store.clone();
        let started = Instant::now();
        let err = writer
            .append(
                &[NewEvent::new("Busy", json!({"trial": trial}), ["k:busy"])],
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, DcbError::LockTimeout(_)),
            "trial {trial}: expected LockTimeout, got {err}"
        );
        assert!(
            started.elapsed() >= Duration::from_millis(150),
            "trial {trial}: timeout returned too quickly ({:?})",
            started.elapsed()
        );
        holder.rollback().await.unwrap();
    }
}

/// A deferred caller transaction that already took a snapshot, then sees another
/// writer commit, must fail the upgrade with `SerializationFailure` (`SQLITE_BUSY_SNAPSHOT`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn deferred_snapshot_upgrade_maps_busy_snapshot_to_serialization_failure() {
    for trial in 0..3 {
        let store = fresh_file_store().await;
        let mut deferred = store.pool().begin().await.unwrap();
        let _: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
            .fetch_one(&mut *deferred)
            .await
            .unwrap();

        store
            .append(
                &[NewEvent::new(
                    "Committed",
                    json!({"trial": trial}),
                    ["k:snap"],
                )],
                None,
            )
            .await
            .unwrap();

        let err = store
            .append_in_tx(
                &mut deferred,
                &[NewEvent::new(
                    "Upgrade",
                    json!({"trial": trial}),
                    ["k:snap2"],
                )],
                None,
            )
            .await
            .unwrap_err();
        assert!(
            matches!(err, DcbError::SerializationFailure(_)),
            "trial {trial}: expected SerializationFailure, got {err}"
        );
        deferred.rollback().await.unwrap();
    }
}

#[tokio::test]
async fn append_in_tx_rejects_inconsistent_cursor_before_savepoint_work() {
    let store = fresh_file_store().await;
    let mut tx = store.begin_immediate().await.unwrap();
    let err = store
        .append_in_tx(
            &mut tx,
            &[NewEvent::new("X", json!({}), ["k:1"])],
            Some(&AppendCondition::after(
                Query::tags(["k:1"]),
                StreamCursor {
                    tx_id: "100".into(),
                    global_position: 5,
                    read_xmin: Some("100".into()),
                },
            )),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DcbError::InconsistentCursor { .. }));
    tx.rollback().await.unwrap();
}

/// Events inserted without the trailing `dcb_counters` update (cancelled
/// `append_in_tx` whose caller then committed) must not permanently wedge
/// the store on the next append's `global_position` primary key.
#[tokio::test]
async fn leftover_events_without_counter_update_do_not_wedge_store() {
    let store = fresh_file_store().await;
    let pool = store.pool();
    let leftover_tag = es_dcb_conformance::unique_tag("wedge");
    let after_tag = es_dcb_conformance::unique_tag("after");

    let (next_tx, next_pos): (i64, i64) =
        sqlx::query_as("SELECT next_tx_id, next_position FROM dcb_counters WHERE id = 1")
            .fetch_one(pool)
            .await
            .unwrap();

    let leftover_id = Uuid::new_v4();
    sqlx::query(
        "INSERT INTO events \
         (global_position, event_id, type, data, metadata, occurred_at, tags, tx_id) \
         VALUES (?, ?, ?, ?, NULL, ?, ?, ?)",
    )
    .bind(next_pos)
    .bind(leftover_id)
    .bind("Leftover")
    .bind("{}")
    .bind("2026-12-30T00:00:00.000000Z")
    .bind(serde_json::to_string(&[leftover_tag.as_str()]).unwrap())
    .bind(next_tx)
    .execute(pool)
    .await
    .unwrap();
    sqlx::query("INSERT INTO event_tags (tag, global_position, tx_id) VALUES (?, ?, ?)")
        .bind(&leftover_tag)
        .bind(next_pos)
        .bind(next_tx)
        .execute(pool)
        .await
        .unwrap();

    let stored = store
        .append(
            &[NewEvent::new("AfterCancel", json!({}), [&after_tag])],
            None,
        )
        .await
        .expect("append after leftover events must not PK-conflict");
    assert_eq!(stored.len(), 1);
    assert!(
        stored[0].global_position > next_pos,
        "recovered position {} must be after leftover {next_pos}",
        stored[0].global_position
    );
    assert_ne!(stored[0].tx_id, next_tx.to_string());

    let loaded = store.load(&Query::all()).await.unwrap();
    assert_eq!(loaded.events.len(), 2);
    assert_eq!(loaded.events[0].event_type, "Leftover");
    assert_eq!(loaded.events[1].event_type, "AfterCancel");
}
