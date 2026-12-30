#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_sqlite::SqliteEventStore;

async fn fresh_store() -> SqliteEventStore {
    let store = SqliteEventStore::in_memory()
        .await
        .expect("open shared-cache in-memory sqlite");
    store.initialize_schema().await.expect("init schema");
    store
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
async fn execute_command_retries_and_succeeds_under_contention() {
    es_dcb_conformance::execute_command_retries_and_succeeds_under_contention(fresh_store().await)
        .await;
}
