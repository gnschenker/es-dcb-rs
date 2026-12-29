use crate::types::StreamCursor;
use thiserror::Error;

/// Typed error model for all DCB event store operations.
#[derive(Debug, Error)]
pub enum DcbError {
    /// Conditional append failed because matching events exist after the expected cursor.
    #[error(
        "concurrency conflict: expected ({}, {}), actual ({}, {})",
        expected.tx_id,
        expected.global_position,
        actual.tx_id,
        actual.global_position
    )]
    Concurrency {
        expected: StreamCursor,
        actual: StreamCursor,
    },

    /// Attempted to append zero events.
    #[error("cannot append an empty event batch")]
    EmptyBatch,

    /// Attempted to load/stream/condition with zero query items.
    #[error("DCB query must contain at least one item")]
    EmptyQuery,

    /// Event type or tag failed validation (empty string).
    #[error("invalid event tag or type: {0}")]
    InvalidTag(String),

    /// `StreamCursor.read_xmin` is inconsistent with `tx_id` (`tx_id >= read_xmin`).
    #[error(
        "inconsistent stream cursor: tx_id '{}' must be strictly less than read_xmin '{:?}'",
        cursor.tx_id,
        cursor.read_xmin
    )]
    InconsistentCursor { cursor: StreamCursor },

    /// PostgreSQL `lock_timeout` / `lock_not_available` (55P03). Retryable.
    #[error("database lock timeout: {0}")]
    LockTimeout(String),

    /// PostgreSQL `deadlock_detected` (40P01). Retryable.
    #[error("database deadlock detected: {0}")]
    Deadlock(String),

    /// PostgreSQL `serialization_failure` (40001). Retryable.
    #[error("database serialization failure: {0}")]
    SerializationFailure(String),

    /// Read-own-writes wait exceeded its configured timeout.
    #[error("timed out waiting for withheld committed events (tx_id {tx_id}) to become visible")]
    ReadOwnWritesTimeout { tx_id: String },

    /// Serialization/deserialization error on event payloads or query parameters.
    #[error("payload serialization error: {0}")]
    Serialization(#[from] serde_json::Error),

    /// Underlying storage / driver error.
    #[error("database error: {0}")]
    Database(String),

    /// Projection lifecycle or handler failure.
    #[error("projection '{name}' error: {message}")]
    Projection { name: String, message: String },
}

impl DcbError {
    /// Returns `true` for lock/deadlock/serialization contention errors that benefit from jittered backoff.
    #[must_use]
    pub fn is_lock_contention(&self) -> bool {
        matches!(
            self,
            Self::LockTimeout(_) | Self::Deadlock(_) | Self::SerializationFailure(_)
        )
    }

    /// Returns `true` for any transient conflict that a DCB command loop may retry by reloading.
    #[must_use]
    pub fn is_transient_conflict(&self) -> bool {
        matches!(self, Self::Concurrency { .. }) || self.is_lock_contention()
    }
}
