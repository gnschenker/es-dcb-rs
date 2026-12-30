//! SQLite Dynamic Consistency Boundary (DCB) event store.
//!
//! Implements [`DcbStore`] with synthetic transaction ids (starting at 3, matching
//! [`InMemoryEventStore`]), WAL + `BEGIN IMMEDIATE` writes, and a JSON tag array
//! plus indexed `event_tags` table. `load_after_min_tx` is a normal load after
//! rejecting non-u64 input: SQLite has no MVCC snapshot lag.
//!
//! [`SqliteEventStore::append_in_tx`] participates in a caller-owned transaction
//! (start it with [`SqliteEventStore::begin_immediate`]). A DCB failure rolls
//! back to a savepoint and **leaves the caller's earlier writes in place**;
//! the caller must roll back to discard side-table rows.
//!
//! [`ProjectionManager`] uses in-process notify after a standalone append commits,
//! plus polling (`PRAGMA data_version` on file databases) for `append_in_tx` and
//! other processes. The in-memory store skips the extra poller so it cannot
//! deadlock on the single pool connection.

mod projections;
mod schema;
mod store;

pub use es_dcb_core as core;
pub use es_dcb_core::{
    AppendCondition, CommandError, CommandRetryConfig, DcbError, DcbStore, InMemoryEventStore,
    LoadResult, NewEvent, Query, QueryItem, StoredEvent, StreamCursor, StreamOptions,
    execute_command,
};
pub use projections::{
    BoxFuture, Projection, ProjectionConfig, ProjectionManager, ProjectionState, ProjectionStatus,
};
pub use schema::{SQL_PROJECTIONS, SQL_SCHEMA, apply_projection_schema, apply_schema};
pub use store::{SqliteEventStore, SqliteEventStoreConfig};
