use crate::DcbStore;
use crate::errors::DcbError;
use crate::query::Query;
use crate::types::{
    AppendCondition, LoadResult, NewEvent, StoredEvent, StreamCursor, StreamOptions,
};
use chrono::Utc;
use std::collections::BTreeSet;
use std::sync::{Arc, RwLock};
use uuid::Uuid;

#[derive(Debug, Default)]
struct Inner {
    events: Vec<StoredEvent>,
    next_position: i64,
    next_tx_id: u64,
}

/// Fast, thread-safe in-memory DCB event store for unit testing slices with zero database I/O.
///
/// Enforces the exact same DCB matching, tag deduplication, validation, and optimistic
/// concurrency rules as `PostgresEventStore`.
#[derive(Debug, Clone, Default)]
pub struct InMemoryEventStore {
    inner: Arc<RwLock<Inner>>,
}

impl InMemoryEventStore {
    /// Creates an empty in-memory DCB store.
    #[must_use]
    pub fn new() -> Self {
        Self {
            inner: Arc::new(RwLock::new(Inner {
                events: Vec::new(),
                next_position: 1,
                next_tx_id: 3, // Match PostgreSQL first normal xid8 >= 3
            })),
        }
    }

    /// Returns a snapshot of all events currently stored (useful in test assertions).
    #[must_use]
    pub fn all_events(&self) -> Vec<StoredEvent> {
        self.inner
            .read()
            .map(|g| g.events.clone())
            .unwrap_or_default()
    }
}

fn cursor_gt(ev: &StoredEvent, after: &StreamCursor) -> bool {
    let ev_tx = ev.tx_id.parse::<u64>().unwrap_or(0);
    let after_tx = after.tx_id.parse::<u64>().unwrap_or(0);
    (ev_tx, ev.global_position) > (after_tx, after.global_position)
}

impl DcbStore for InMemoryEventStore {
    async fn load(&self, query: &Query) -> Result<LoadResult, DcbError> {
        query.validate()?;
        let guard = self
            .inner
            .read()
            .map_err(|_| DcbError::Database("in-memory store lock poisoned".to_string()))?;

        let read_xmin = guard.next_tx_id.to_string();
        let events: Vec<StoredEvent> = guard
            .events
            .iter()
            .filter(|e| query.matches(&e.event_type, &e.tags))
            .cloned()
            .collect();

        let position = match events.last() {
            Some(last) => StreamCursor {
                tx_id: last.tx_id.clone(),
                global_position: last.global_position,
                read_xmin: Some(read_xmin),
            },
            None => StreamCursor::origin_with_xmin(read_xmin),
        };

        Ok(LoadResult { events, position })
    }

    async fn append(
        &self,
        events: &[NewEvent],
        condition: Option<&AppendCondition>,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        if events.is_empty() {
            return Err(DcbError::EmptyBatch);
        }
        for ev in events {
            ev.validate()?;
        }

        if let Some(cond) = condition {
            cond.fail_if_events_match.validate()?;
            if let Some(ref after) = cond.after
                && !after.is_consistent()
            {
                return Err(DcbError::InconsistentCursor {
                    cursor: after.clone(),
                });
            }
        }

        let mut guard = self
            .inner
            .write()
            .map_err(|_| DcbError::Database("in-memory store lock poisoned".to_string()))?;

        if let Some(cond) = condition {
            let violated = guard.events.iter().any(|ev| {
                if !cond.fail_if_events_match.matches(&ev.event_type, &ev.tags) {
                    return false;
                }
                match &cond.after {
                    Some(after) => cursor_gt(ev, after),
                    None => true,
                }
            });

            if violated {
                let actual = guard
                    .events
                    .iter()
                    .rev()
                    .find(|ev| cond.fail_if_events_match.matches(&ev.event_type, &ev.tags))
                    .map_or_else(StreamCursor::origin, StoredEvent::cursor);

                return Err(DcbError::Concurrency {
                    expected: cond.after.clone().unwrap_or_else(StreamCursor::origin),
                    actual,
                });
            }
        }

        let tx_id = guard.next_tx_id.to_string();
        guard.next_tx_id += 1;

        let now = Utc::now();
        let mut stored = Vec::with_capacity(events.len());
        for ev in events {
            let pos = guard.next_position;
            guard.next_position += 1;

            let dedup_tags: Vec<String> = ev
                .tags
                .iter()
                .cloned()
                .collect::<BTreeSet<_>>()
                .into_iter()
                .collect();

            let row = StoredEvent {
                global_position: pos,
                event_id: Uuid::new_v4(),
                event_type: ev.event_type.clone(),
                data: ev.data.clone(),
                metadata: ev.metadata.clone(),
                occurred_at: now,
                tags: dedup_tags,
                tx_id: tx_id.clone(),
            };
            guard.events.push(row.clone());
            stored.push(row);
        }

        Ok(stored)
    }

    async fn read_batch(
        &self,
        query: &Query,
        options: &StreamOptions,
    ) -> Result<Vec<StoredEvent>, DcbError> {
        query.validate()?;
        let guard = self
            .inner
            .read()
            .map_err(|_| DcbError::Database("in-memory store lock poisoned".to_string()))?;

        let batch: Vec<StoredEvent> = guard
            .events
            .iter()
            .filter(|ev| {
                query.matches(&ev.event_type, &ev.tags) && cursor_gt(ev, &options.after_cursor)
            })
            .take(options.batch_size)
            .cloned()
            .collect();

        Ok(batch)
    }
}
