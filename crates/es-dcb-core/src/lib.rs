//! Core Dynamic Consistency Boundary (DCB) event sourcing primitives.
//!
//! Zero database driver dependencies — use `es-dcb-pg` for PostgreSQL or
//! [`InMemoryEventStore`] for fast, deterministic slice unit tests.

mod errors;
mod memory;
mod query;
mod types;

pub use errors::DcbError;
pub use memory::InMemoryEventStore;
pub use query::{Query, QueryItem};
pub use types::{AppendCondition, LoadResult, NewEvent, StoredEvent, StreamCursor, StreamOptions};

use std::future::Future;
use std::time::Duration;

/// Core DCB event store contract implemented by both `PostgresEventStore` and [`InMemoryEventStore`].
pub trait DcbStore: Send + Sync {
    /// Loads all committed-visible events matching `query`, ordered by `(tx_id, global_position)`,
    /// along with the snapshot-bound [`StreamCursor`] to pass into `append()`.
    fn load(&self, query: &Query) -> impl Future<Output = Result<LoadResult, DcbError>> + Send;

    /// Loads committed-visible events matching `query`, waiting if necessary until `min_tx_id`
    /// is visible (`pg_snapshot_xmin > min_tx_id`). Defaults to [`Self::load`] for stores
    /// without MVCC snapshot lag (such as [`InMemoryEventStore`]).
    fn load_after_min_tx(
        &self,
        query: &Query,
        _min_tx_id: &str,
    ) -> impl Future<Output = Result<LoadResult, DcbError>> + Send {
        self.load(query)
    }

    /// Atomically persists `events`. Pass `Some(condition)` to enforce DCB optimistic concurrency.
    fn append(
        &self,
        events: &[NewEvent],
        condition: Option<&AppendCondition>,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, DcbError>> + Send;

    /// Reads one keyset-paginated batch of committed events after `options.after_cursor`.
    fn read_batch(
        &self,
        query: &Query,
        options: &StreamOptions,
    ) -> impl Future<Output = Result<Vec<StoredEvent>, DcbError>> + Send;
}

/// Configuration for [`execute_command`] conflict retries.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CommandRetryConfig {
    /// Total attempts before surfacing a conflict (default: 4 = 1 initial + 3 retries).
    pub max_attempts: u32,
    /// Base backoff delay for lock/deadlock contention (doubled per attempt, default: 25ms).
    pub base_backoff: Duration,
}

impl Default for CommandRetryConfig {
    fn default() -> Self {
        Self {
            max_attempts: 4,
            base_backoff: Duration::from_millis(25),
        }
    }
}

/// Outcome of a DCB command execution: either a domain refusal `E` or a store error [`DcbError`].
#[derive(Debug, thiserror::Error)]
pub enum CommandError<E> {
    #[error(transparent)]
    Domain(E),
    #[error(transparent)]
    Store(#[from] DcbError),
}

/// Executes a standard DCB state-change slice:
/// `load(boundary)` → `fold(initial, evolve)` → `decide(state)` → conditional `append()`.
///
/// Automatically retries transient DCB concurrency and lock contention errors up to
/// `retry.max_attempts`, reloading fresh state on every retry. When a `Concurrency` conflict
/// reports an `actual.tx_id` that was withheld by a concurrent transaction's snapshot horizon,
/// the retry uses [`DcbStore::load_after_min_tx`] to wait cleanly rather than burning attempts.
pub async fn execute_command<S, State, DomainErr, FInit, FEvolve, FDecide>(
    store: &S,
    boundary: &Query,
    initial_state: FInit,
    evolve: FEvolve,
    decide: FDecide,
    retry: CommandRetryConfig,
) -> Result<Vec<StoredEvent>, CommandError<DomainErr>>
where
    S: DcbStore,
    FInit: Fn() -> State,
    FEvolve: Fn(State, &StoredEvent) -> State,
    FDecide: Fn(&State) -> Result<Vec<NewEvent>, DomainErr>,
{
    let max_attempts = retry.max_attempts.max(1);
    let mut min_tx_to_see: Option<String> = None;

    for attempt in 1..=max_attempts {
        let loaded = match min_tx_to_see.as_deref() {
            Some(tx) if tx != "0" => store.load_after_min_tx(boundary, tx).await?,
            _ => store.load(boundary).await?,
        };
        let state = loaded.events.iter().fold(initial_state(), &evolve);
        let new_events = decide(&state).map_err(CommandError::Domain)?;
        if new_events.is_empty() {
            return Ok(Vec::new());
        }
        let condition = AppendCondition::after(boundary.clone(), loaded.position);
        match store.append(&new_events, Some(&condition)).await {
            Ok(stored) => return Ok(stored),
            Err(err) if err.is_transient_conflict() && attempt < max_attempts => {
                if let DcbError::Concurrency { ref actual, .. } = err {
                    min_tx_to_see = Some(actual.tx_id.clone());
                } else if err.is_lock_contention() {
                    let shift = (attempt - 1).min(6);
                    let delay = retry.base_backoff.saturating_mul(1u32 << shift);
                    tokio::time::sleep(delay).await;
                }
            }
            Err(err) => return Err(CommandError::Store(err)),
        }
    }
    Err(CommandError::Store(DcbError::Concurrency {
        expected: StreamCursor::origin(),
        actual: StreamCursor::origin(),
    }))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn query_matching_semantics() {
        let q = Query::types_and_tags(["OrderCreated", "OrderShipped"], ["order:1", "tenant:a"])
            .or(QueryItem::all().with_types(["GlobalReset"]));

        assert!(q.matches(
            "OrderCreated",
            &["order:1".into(), "tenant:a".into(), "extra:x".into()]
        ));
        assert!(!q.matches("OrderCreated", &["order:1".into()])); // missing tenant:a (AND)
        assert!(!q.matches("OrderCancelled", &["order:1".into(), "tenant:a".into()]));
        assert!(q.matches("GlobalReset", &[])); // second item OR
    }

    #[test]
    fn cursor_consistency_checks() {
        assert!(StreamCursor::origin().is_consistent());
        assert!(StreamCursor::origin_with_xmin("10").is_consistent());
        assert!(
            StreamCursor {
                tx_id: "9".into(),
                global_position: 5,
                read_xmin: Some("10".into()),
            }
            .is_consistent()
        );
        assert!(
            !StreamCursor {
                tx_id: "10".into(),
                global_position: 5,
                read_xmin: Some("10".into()),
            }
            .is_consistent()
        );
    }

    #[tokio::test]
    async fn in_memory_store_enforces_dcb_concurrency() {
        let store = InMemoryEventStore::new();
        let boundary = Query::tags(["board:1"]);

        let first = store.load(&boundary).await.unwrap();
        assert!(first.events.is_empty());

        let ev1 = NewEvent::new("BoardCreated", json!({"name": "A"}), ["board:1"]);
        store
            .append(
                &[ev1],
                Some(&AppendCondition::after(
                    boundary.clone(),
                    first.position.clone(),
                )),
            )
            .await
            .unwrap();

        // Stale cursor must fail with Concurrency error.
        let ev2 = NewEvent::new("BoardCreated", json!({"name": "B"}), ["board:1"]);
        let err = store
            .append(
                &[ev2],
                Some(&AppendCondition::after(boundary.clone(), first.position)),
            )
            .await
            .unwrap_err();
        assert!(matches!(err, DcbError::Concurrency { .. }));
    }

    #[tokio::test]
    async fn execute_command_runs_load_evolve_decide_append() {
        let store = InMemoryEventStore::new();
        let boundary = Query::tags(["counter:1"]);

        let stored = execute_command(
            &store,
            &boundary,
            || 0u64,
            |acc, _| acc + 1,
            |&count| -> Result<Vec<NewEvent>, &'static str> {
                if count >= 2 {
                    return Err("LIMIT_REACHED");
                }
                Ok(vec![NewEvent::new(
                    "Incremented",
                    json!({"next": count + 1}),
                    ["counter:1"],
                )])
            },
            CommandRetryConfig::default(),
        )
        .await
        .unwrap();

        assert_eq!(stored.len(), 1);
        assert_eq!(stored[0].data["next"], 1);
    }
}
