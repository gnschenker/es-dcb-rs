//! PostgreSQL Dynamic Consistency Boundary (DCB) event store.
//!
//! Backed by a canonical SQL/PLpgSQL core (`sql/*.sql`) providing:
//! - Single-round-trip committed `load()` (`dcb_load`)
//! - Single-round-trip atomic `append()` (`dcb_append`) with 64-bit `hashtextextended` advisory locks
//! - First-class [`PostgresEventStore::append_in_tx`] for atomic side-table participation
//! - Clean read-own-writes via [`PostgresEventStore::load_after_min_tx`]
//! - Gap-free `LISTEN/NOTIFY` [`ProjectionManager`] with atomic handler + checkpoint commits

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
pub use schema::{
    SQL_DCB_FUNCTIONS, SQL_PROJECTIONS, SQL_SCHEMA, apply_projection_schema, apply_schema,
};
pub use store::{PostgresEventStore, PostgresEventStoreConfig};
