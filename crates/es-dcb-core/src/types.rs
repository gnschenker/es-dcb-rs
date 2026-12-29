use crate::errors::DcbError;
use crate::query::Query;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use uuid::Uuid;

/// Commit-order-safe cursor in `(tx_id, global_position)` order.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamCursor {
    /// PostgreSQL `xid8` transaction id rendered as base-10 string (`"0"` at origin).
    pub tx_id: String,
    /// Monotonic `BIGSERIAL` sequence position (`0` at origin).
    pub global_position: i64,
    /// Snapshot `pg_snapshot_xmin` captured during `load()`.
    /// Every committed-visible row satisfies `tx_id < read_xmin`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub read_xmin: Option<String>,
}

impl StreamCursor {
    /// Cursor strictly before every event in the store.
    #[must_use]
    pub fn origin() -> Self {
        Self {
            tx_id: "0".to_string(),
            global_position: 0,
            read_xmin: None,
        }
    }

    /// Origin cursor bound to a snapshot `read_xmin`.
    #[must_use]
    pub fn origin_with_xmin(read_xmin: impl Into<String>) -> Self {
        Self {
            tx_id: "0".to_string(),
            global_position: 0,
            read_xmin: Some(read_xmin.into()),
        }
    }

    /// Cursor pointing at a specific stored event (without a foreign `read_xmin`).
    #[must_use]
    pub fn from_event(event: &StoredEvent) -> Self {
        Self {
            tx_id: event.tx_id.clone(),
            global_position: event.global_position,
            read_xmin: None,
        }
    }

    /// Verifies that if `read_xmin` is present, `tx_id < read_xmin` as unsigned 64-bit xid8 values.
    #[must_use]
    pub fn is_consistent(&self) -> bool {
        let Some(ref xmin) = self.read_xmin else {
            return true;
        };
        let Ok(tx) = self.tx_id.parse::<u64>() else {
            return false;
        };
        let Ok(x) = xmin.parse::<u64>() else {
            return false;
        };
        tx < x
    }
}

/// Uncommitted event to append to the store.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct NewEvent {
    #[serde(rename = "type")]
    pub event_type: String,
    pub data: Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<Value>,
    #[serde(default)]
    pub tags: Vec<String>,
}

impl NewEvent {
    /// Creates a new event with explicit type, JSON payload, and tags.
    #[must_use]
    pub fn new(
        event_type: impl Into<String>,
        data: Value,
        tags: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        Self {
            event_type: event_type.into(),
            data,
            metadata: None,
            tags: tags.into_iter().map(Into::into).collect(),
        }
    }

    /// Convenience constructor that serializes any `Serialize` domain payload.
    pub fn from_payload<T: Serialize>(
        event_type: impl Into<String>,
        payload: &T,
        tags: impl IntoIterator<Item = impl Into<String>>,
    ) -> Result<Self, DcbError> {
        let data = serde_json::to_value(payload)?;
        Ok(Self::new(event_type, data, tags))
    }

    /// Attaches structured JSON metadata (e.g. actor provenance, changeId).
    #[must_use]
    pub fn with_metadata(mut self, metadata: Value) -> Self {
        self.metadata = Some(metadata);
        self
    }

    /// Validates that event type and tags are non-empty and data is not null.
    pub fn validate(&self) -> Result<(), DcbError> {
        if self.event_type.is_empty() {
            return Err(DcbError::InvalidTag(
                "event type must be non-empty".to_string(),
            ));
        }
        if self.data.is_null() {
            return Err(DcbError::InvalidTag(
                "event data must not be null".to_string(),
            ));
        }
        for tag in &self.tags {
            if tag.is_empty() {
                return Err(DcbError::InvalidTag(
                    "event tag must be non-empty".to_string(),
                ));
            }
        }
        Ok(())
    }
}

/// Persisted event returned from `load`, `append`, or `stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct StoredEvent {
    pub global_position: i64,
    pub event_id: Uuid,
    #[serde(rename = "type")]
    pub event_type: String,
    pub data: Value,
    pub metadata: Option<Value>,
    pub occurred_at: DateTime<Utc>,
    pub tags: Vec<String>,
    pub tx_id: String,
}

impl StoredEvent {
    /// Deserializes `self.data` into a strongly typed domain struct.
    pub fn parse_data<T: for<'de> Deserialize<'de>>(&self) -> Result<T, DcbError> {
        Ok(serde_json::from_value(self.data.clone())?)
    }

    /// Returns the `(tx_id, global_position)` cursor for this event.
    #[must_use]
    pub fn cursor(&self) -> StreamCursor {
        StreamCursor::from_event(self)
    }
}

/// Result of a committed-only DCB `load()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LoadResult {
    pub events: Vec<StoredEvent>,
    /// Pass unchanged to [`AppendCondition::after`] to protect the decision boundary.
    pub position: StreamCursor,
}

/// Optimistic concurrency guard for conditional `append()`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendCondition {
    pub fail_if_events_match: Query,
    /// When `None`, fails if *any* event matching `fail_if_events_match` exists at all.
    pub after: Option<StreamCursor>,
}

impl AppendCondition {
    /// Fails if any event matching `query` exists after `position`.
    #[must_use]
    pub fn after(fail_if_events_match: Query, position: StreamCursor) -> Self {
        Self {
            fail_if_events_match,
            after: Some(position),
        }
    }

    /// Fails if any event matching `query` exists anywhere in the store.
    #[must_use]
    pub fn fail_if_any(fail_if_events_match: Query) -> Self {
        Self {
            fail_if_events_match,
            after: None,
        }
    }
}

/// Options for keyset-paginated committed streaming.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StreamOptions {
    pub after_cursor: StreamCursor,
    pub batch_size: usize,
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            after_cursor: StreamCursor::origin(),
            batch_size: 100,
        }
    }
}
