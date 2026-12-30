//! Portable [`DcbStore`](es_dcb_core::DcbStore) conformance tests.
//!
//! Schema initialization is not part of `DcbStore`. Backends that have an
//! inherent `initialize_schema` (Postgres, SQLite) must call it from their
//! `#[tokio::test]` wrapper before
//! [`schema_initialization_is_idempotent_and_basic_load_append_works`]. A
//! generic boxed callback cannot hold sqlx's `Executor<'_>` future. In-memory
//! has no schema. The other three cases need only [`DcbStore`].
//!
//! These helpers are meant to be called from `#[tokio::test]` functions and
//! panic on failure, matching ordinary integration tests.

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use es_dcb_core::{
    AppendCondition, CommandRetryConfig, DcbError, DcbStore, NewEvent, Query, QueryItem,
    StreamCursor, StreamOptions, execute_command,
};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::Barrier;

/// Tag unique to a test run so shared databases (Postgres) stay isolated.
#[must_use]
pub fn unique_tag(prefix: &str) -> String {
    format!("{prefix}:{}", uuid::Uuid::new_v4())
}

/// Basic load/append round-trip after the caller has initialized schema
/// (idempotently) via its inherent method.
pub async fn schema_initialization_is_idempotent_and_basic_load_append_works<S>(store: &S)
where
    S: DcbStore,
{
    let tag = unique_tag("order");
    let q = Query::types_and_tags(["OrderCreated", "OrderShipped"], [&tag]);

    let empty = store.load(&q).await.unwrap();
    assert!(empty.events.is_empty());
    assert_eq!(empty.position.tx_id, "0");
    assert_eq!(empty.position.global_position, 0);
    assert!(empty.position.read_xmin.is_some());

    let e1 = NewEvent::new("OrderCreated", json!({"amount": 42}), [&tag, &tag])
        .with_metadata(json!({"actor": "agent-1"}));
    let e2 = NewEvent::new("OrderShipped", json!({"carrier": "dhl"}), [&tag]);

    let appended = store
        .append(
            &[e1, e2],
            Some(&AppendCondition::after(q.clone(), empty.position)),
        )
        .await
        .unwrap();

    assert_eq!(appended.len(), 2);
    assert!(appended[0].global_position < appended[1].global_position);
    assert_eq!(appended[0].tags, vec![tag.clone()]); // deduplicated
    assert_eq!(appended[0].metadata, Some(json!({"actor": "agent-1"})));
    assert_eq!(appended[1].metadata, None);

    let loaded = store.load(&q).await.unwrap();
    assert_eq!(loaded.events.len(), 2);
    assert_eq!(loaded.events[0].event_type, "OrderCreated");
    assert_eq!(loaded.events[1].event_type, "OrderShipped");
    assert_eq!(loaded.position.global_position, appended[1].global_position);
}

/// Validation errors for empty batch, empty query, invalid tag, inconsistent cursor.
pub async fn validation_rejects_empty_batch_empty_query_invalid_tag_and_inconsistent_cursor<S>(
    store: &S,
) where
    S: DcbStore,
{
    assert!(matches!(
        store.append(&[], None).await,
        Err(DcbError::EmptyBatch)
    ));
    assert!(matches!(
        store.load(&Query::new(vec![])).await,
        Err(DcbError::EmptyQuery)
    ));
    assert!(matches!(
        store
            .append(&[NewEvent::new("X", json!({}), [""])], None)
            .await,
        Err(DcbError::InvalidTag(_))
    ));

    let bad_cursor = StreamCursor {
        tx_id: "100".into(),
        global_position: 5,
        read_xmin: Some("100".into()),
    };
    let cond = AppendCondition::after(Query::tags([unique_tag("bad")]), bad_cursor);
    assert!(matches!(
        store
            .append(&[NewEvent::new("X", json!({}), ["k:1"])], Some(&cond))
            .await,
        Err(DcbError::InconsistentCursor { .. })
    ));
}

/// Eight concurrent conditional appends: exactly one winner per round, five rounds.
pub async fn high_contention_eight_way_race_has_exact_single_winner_per_round<S>(store: S)
where
    S: DcbStore + Send + Sync + 'static,
{
    let store = Arc::new(store);
    let tag = unique_tag("race");
    let q = Query::types_and_tags(["SeatBooked"], [&tag]);

    let mut total_wins = 0usize;
    let mut total_conflicts = 0usize;

    for round in 0..5 {
        let loaded = store.load(&q).await.unwrap();
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();

        for writer in 0..8 {
            let store = Arc::clone(&store);
            let q = q.clone();
            let pos = loaded.position.clone();
            let tag = tag.clone();
            let barrier = Arc::clone(&barrier);

            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let ev = NewEvent::new(
                    "SeatBooked",
                    json!({"round": round, "writer": writer}),
                    [tag],
                );
                store
                    .append(&[ev], Some(&AppendCondition::after(q, pos)))
                    .await
            }));
        }

        let mut round_wins = 0usize;
        for h in handles {
            match h.await.unwrap() {
                Ok(_) => {
                    round_wins += 1;
                    total_wins += 1;
                }
                Err(DcbError::Concurrency { actual, .. }) => {
                    assert!(actual.global_position > 0);
                    total_conflicts += 1;
                }
                Err(other) => panic!("unexpected error in race: {other}"),
            }
        }
        assert_eq!(round_wins, 1, "exactly one winner per 8-way round");
    }

    assert_eq!(total_wins, 5);
    assert_eq!(total_conflicts, 35);
    assert_eq!(store.load(&q).await.unwrap().events.len(), 5);
}

/// Four concurrent `execute_command` loops all eventually append.
pub async fn execute_command_retries_and_succeeds_under_contention<S>(store: S)
where
    S: DcbStore + Send + Sync + 'static,
{
    let store = Arc::new(store);
    let tag = unique_tag("cmd");
    let q = Query::tags([&tag]);

    let mut handles = Vec::new();
    for i in 0..4 {
        let store = Arc::clone(&store);
        let q = q.clone();
        let tag = tag.clone();
        handles.push(tokio::spawn(async move {
            execute_command(
                store.as_ref(),
                &q,
                || 0usize,
                |n, _| n + 1,
                |&count| -> Result<Vec<NewEvent>, &'static str> {
                    Ok(vec![NewEvent::new(
                        "Step",
                        json!({"by": i, "seq": count + 1}),
                        [tag.clone()],
                    )])
                },
                CommandRetryConfig {
                    max_attempts: 8,
                    base_backoff: Duration::from_millis(5),
                },
            )
            .await
        }));
    }

    let mut max_tx = 0u64;
    for h in handles {
        let stored = h.await.unwrap().expect("all 4 commands eventually succeed");
        let tx = stored[0].tx_id.parse::<u64>().unwrap();
        max_tx = max_tx.max(tx);
    }
    assert_eq!(
        store
            .load_after_min_tx(&q, &max_tx.to_string())
            .await
            .unwrap()
            .events
            .len(),
        4
    );
}

/// Keyset `read_batch` returns events in commit order across pages.
pub async fn read_batch_pages_events_in_commit_order<S>(store: &S)
where
    S: DcbStore,
{
    let tag = unique_tag("page");
    let events: Vec<NewEvent> = (0..5)
        .map(|i| NewEvent::new("Tick", json!({"i": i}), [&tag]))
        .collect();
    let stored = store.append(&events, None).await.unwrap();
    assert_eq!(stored.len(), 5);

    let q = Query::tags([&tag]);
    let mut cursor = StreamCursor::origin();
    let mut streamed = Vec::new();
    loop {
        let batch = store
            .read_batch(
                &q,
                &StreamOptions {
                    after_cursor: cursor,
                    batch_size: 2,
                },
            )
            .await
            .unwrap();
        if batch.is_empty() {
            break;
        }
        assert!(batch.len() <= 2);
        cursor = batch.last().unwrap().cursor();
        streamed.extend(batch);
    }
    assert_eq!(streamed.len(), 5);
    for (i, ev) in streamed.iter().enumerate() {
        assert_eq!(ev.event_id, stored[i].event_id);
        assert_eq!(ev.data["i"], i);
    }
}

/// Query items are OR-ed; tags within an item are AND-ed.
pub async fn query_matches_or_items_and_all_required_tags<S>(store: &S)
where
    S: DcbStore,
{
    let order = unique_tag("order");
    let tenant = unique_tag("tenant");
    let other = unique_tag("other");

    store
        .append(
            &[
                NewEvent::new("OrderCreated", json!({}), [&order, &tenant]),
                NewEvent::new("OrderShipped", json!({}), [&order]),
                NewEvent::new("GlobalReset", json!({}), [&other]),
                NewEvent::new("Ignored", json!({}), [&tenant]),
            ],
            None,
        )
        .await
        .unwrap();

    let and_loaded = store.load(&Query::tags([&order, &tenant])).await.unwrap();
    assert_eq!(and_loaded.events.len(), 1);
    assert_eq!(and_loaded.events[0].event_type, "OrderCreated");

    // Type-only items would match leftover rows on a shared Postgres database;
    // keep the GlobalReset arm scoped to this run's unique tag.
    let or_q = Query::types_and_tags(["OrderCreated"], [&order]).or(QueryItem::all()
        .with_types(["GlobalReset"])
        .with_tags([&other]));
    let or_loaded = store.load(&or_q).await.unwrap();
    assert_eq!(or_loaded.events.len(), 2);
    assert_eq!(or_loaded.events[0].event_type, "OrderCreated");
    assert_eq!(or_loaded.events[1].event_type, "GlobalReset");
}
