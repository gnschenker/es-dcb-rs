//! SQLite Dynamic Consistency Boundary (DCB) event store.
//!
//! Implements [`DcbStore`] with synthetic transaction ids (starting at 3, matching
//! [`InMemoryEventStore`]), WAL + `BEGIN IMMEDIATE` writes, and a JSON tag array
//! plus indexed `event_tags` table. `load_after_min_tx` is a normal load after
//! rejecting non-u64 input: SQLite has no MVCC snapshot lag.

mod schema;
mod store;

pub use es_dcb_core as core;
pub use es_dcb_core::{
    AppendCondition, CommandError, CommandRetryConfig, DcbError, DcbStore, InMemoryEventStore,
    LoadResult, NewEvent, Query, QueryItem, StoredEvent, StreamCursor, StreamOptions,
    execute_command,
};
pub use schema::{SQL_SCHEMA, apply_schema};
pub use store::{SqliteEventStore, SqliteEventStoreConfig};
