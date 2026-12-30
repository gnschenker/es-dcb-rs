#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_core::InMemoryEventStore;

#[tokio::test]
async fn schema_initialization_is_idempotent_and_basic_load_append_works() {
    let store = InMemoryEventStore::new();
    es_dcb_conformance::schema_initialization_is_idempotent_and_basic_load_append_works(&store)
        .await;
}

#[tokio::test]
async fn validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor() {
    es_dcb_conformance::validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor(
        &InMemoryEventStore::new(),
    )
    .await;
}

#[tokio::test]
async fn high_contention_eight_way_race_has_exact_single_winner_per_round() {
    es_dcb_conformance::high_contention_eight_way_race_has_exact_single_winner_per_round(
        InMemoryEventStore::new(),
    )
    .await;
}

#[tokio::test]
async fn execute_command_retries_and_succeeds_under_contention() {
    es_dcb_conformance::execute_command_retries_and_succeeds_under_contention(
        InMemoryEventStore::new(),
    )
    .await;
}
