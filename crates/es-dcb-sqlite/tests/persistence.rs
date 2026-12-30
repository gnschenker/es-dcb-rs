#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_sqlite::{DcbStore, NewEvent, Query, SqliteEventStore};
use serde_json::json;
use uuid::Uuid;

#[tokio::test]
async fn events_and_counters_survive_reopen() {
    let path = std::env::temp_dir().join(format!("es-dcb-persist-{}.sqlite", Uuid::new_v4()));
    let tag = es_dcb_conformance::unique_tag("persist");
    let q = Query::tags([&tag]);

    let first_id;
    let first_tx;
    {
        let store = SqliteEventStore::connect(&path).await.unwrap();
        store.initialize_schema().await.unwrap();
        let stored = store
            .append(&[NewEvent::new("Persisted", json!({"n": 1}), [&tag])], None)
            .await
            .unwrap();
        first_id = stored[0].event_id;
        first_tx = stored[0].tx_id.clone();
        drop(store);
    }

    let store = SqliteEventStore::connect(&path).await.unwrap();
    store.initialize_schema().await.unwrap();
    let loaded = store.load(&q).await.unwrap();
    assert_eq!(loaded.events.len(), 1);
    assert_eq!(loaded.events[0].event_id, first_id);
    assert_eq!(loaded.events[0].tx_id, first_tx);

    let stored2 = store
        .append(&[NewEvent::new("Persisted", json!({"n": 2}), [&tag])], None)
        .await
        .unwrap();
    assert_ne!(stored2[0].tx_id, first_tx);
    assert!(stored2[0].global_position > loaded.events[0].global_position);

    let loaded2 = store.load(&q).await.unwrap();
    assert_eq!(loaded2.events.len(), 2);
}

#[tokio::test]
async fn schema_init_on_existing_file_is_idempotent() {
    let path = std::env::temp_dir().join(format!("es-dcb-persist-init-{}.sqlite", Uuid::new_v4()));
    let store = SqliteEventStore::connect(&path).await.unwrap();
    store.initialize_schema().await.unwrap();
    store.initialize_projection_schema().await.unwrap();
    store.initialize_schema().await.unwrap();
    store.initialize_projection_schema().await.unwrap();

    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM dcb_counters")
        .fetch_one(store.pool())
        .await
        .unwrap();
    assert_eq!(n, 1);
}
