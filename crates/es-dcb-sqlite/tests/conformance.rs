#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_sqlite::{
    AppendCondition, DcbError, DcbStore, NewEvent, Query, SqliteEventStore, StreamCursor,
    StreamOptions,
};
use serde_json::json;
use uuid::Uuid;

async fn fresh_memory_store() -> SqliteEventStore {
    let store = SqliteEventStore::in_memory()
        .await
        .expect("open in-memory sqlite");
    store.initialize_schema().await.expect("init schema");
    store
}

async fn fresh_file_store() -> SqliteEventStore {
    let path = std::env::temp_dir().join(format!("es-dcb-{}.sqlite", Uuid::new_v4()));
    let store = SqliteEventStore::connect(&path)
        .await
        .expect("open file sqlite");
    store.initialize_schema().await.expect("init schema");
    store
}

#[tokio::test]
async fn schema_initialization_is_idempotent_and_basic_load_append_works() {
    let store = fresh_memory_store().await;
    store.initialize_schema().await.unwrap();
    es_dcb_conformance::schema_initialization_is_idempotent_and_basic_load_append_works(&store)
        .await;
}

#[tokio::test]
async fn validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor() {
    es_dcb_conformance::validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor(
        &fresh_memory_store().await,
    )
    .await;
}

#[tokio::test]
async fn high_contention_eight_way_race_has_exact_single_winner_per_round() {
    es_dcb_conformance::high_contention_eight_way_race_has_exact_single_winner_per_round(
        fresh_memory_store().await,
    )
    .await;
}

#[tokio::test]
async fn execute_command_retries_and_succeeds_under_contention() {
    es_dcb_conformance::execute_command_retries_and_succeeds_under_contention(
        fresh_memory_store().await,
    )
    .await;
}

#[tokio::test]
async fn read_batch_pages_events_in_commit_order() {
    es_dcb_conformance::read_batch_pages_events_in_commit_order(&fresh_memory_store().await).await;
}

#[tokio::test]
async fn query_matches_or_items_and_all_required_tags() {
    es_dcb_conformance::query_matches_or_items_and_all_required_tags(&fresh_memory_store().await)
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn file_schema_initialization_is_idempotent_and_basic_load_append_works() {
    let store = fresh_file_store().await;
    store.initialize_schema().await.unwrap();
    es_dcb_conformance::schema_initialization_is_idempotent_and_basic_load_append_works(&store)
        .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn file_validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor() {
    es_dcb_conformance::validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor(
        &fresh_file_store().await,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn file_high_contention_eight_way_race_has_exact_single_winner_per_round() {
    es_dcb_conformance::high_contention_eight_way_race_has_exact_single_winner_per_round(
        fresh_file_store().await,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn file_execute_command_retries_and_succeeds_under_contention() {
    es_dcb_conformance::execute_command_retries_and_succeeds_under_contention(
        fresh_file_store().await,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn file_read_batch_pages_events_in_commit_order() {
    es_dcb_conformance::read_batch_pages_events_in_commit_order(&fresh_file_store().await).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 8)]
async fn file_query_matches_or_items_and_all_required_tags() {
    es_dcb_conformance::query_matches_or_items_and_all_required_tags(&fresh_file_store().await)
        .await;
}

#[tokio::test]
async fn load_after_min_tx_is_immediate_read_your_writes() {
    let store = fresh_memory_store().await;
    let tag = es_dcb_conformance::unique_tag("row");
    let q = Query::tags([&tag]);

    let stored = store
        .append(&[NewEvent::new("Created", json!({"v": 1}), [&tag])], None)
        .await
        .unwrap();
    let my_tx = stored[0].tx_id.clone();

    let loaded = store.load_after_min_tx(&q, &my_tx).await.unwrap();
    assert_eq!(loaded.events.len(), 1);
    assert_eq!(loaded.events[0].event_id, stored[0].event_id);

    let err = store.load_after_min_tx(&q, "nope").await.unwrap_err();
    assert!(
        matches!(err, DcbError::InvalidTag(_)),
        "invalid min_tx_id must be InvalidTag like Postgres, got {err}"
    );
}

#[tokio::test]
async fn append_rejects_unparsable_cursor_tx_id() {
    let store = fresh_memory_store().await;
    let cond = AppendCondition::after(
        Query::tags([es_dcb_conformance::unique_tag("bad")]),
        StreamCursor {
            tx_id: "not-a-number".into(),
            global_position: 1,
            read_xmin: None,
        },
    );
    let err = store
        .append(&[NewEvent::new("X", json!({}), ["k:1"])], Some(&cond))
        .await
        .unwrap_err();
    assert!(
        matches!(err, DcbError::Database(_)),
        "unparsable xid8-style tx_id is a Database error on Postgres, got {err}"
    );

    let overflow = AppendCondition::after(
        Query::tags([es_dcb_conformance::unique_tag("big")]),
        StreamCursor {
            tx_id: "18446744073709551615".into(), // u64::MAX, not a SQLite INTEGER
            global_position: 1,
            read_xmin: None,
        },
    );
    let err = store
        .append(&[NewEvent::new("X", json!({}), ["k:1"])], Some(&overflow))
        .await
        .unwrap_err();
    assert!(matches!(err, DcbError::Database(_)));

    let err = store
        .read_batch(
            &Query::tags(["k:1"]),
            &StreamOptions {
                after_cursor: StreamCursor {
                    tx_id: "nope".into(),
                    global_position: 0,
                    read_xmin: None,
                },
                batch_size: 10,
            },
        )
        .await
        .unwrap_err();
    assert!(matches!(err, DcbError::Database(_)));
}

#[tokio::test]
async fn append_rejects_event_type_longer_than_255_chars() {
    let store = fresh_memory_store().await;
    let too_long = "A".repeat(256);
    let err = store
        .append(&[NewEvent::new(too_long, json!({}), ["k:1"])], None)
        .await
        .unwrap_err();
    assert!(matches!(err, DcbError::InvalidTag(_)));

    let ok_type = "B".repeat(255);
    let stored = store
        .append(&[NewEvent::new(ok_type, json!({}), ["k:1"])], None)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);
}
