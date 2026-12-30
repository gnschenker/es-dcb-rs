# CLAUDE.md — es-dcb-rs

AI-agent-first Dynamic Consistency Boundary (DCB) Event Sourcing library in Rust on PostgreSQL, plus an embedded SQLite backend.

## Quick Verification Commands

```bash
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p es-dcb-core
TEST_DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5433/es_dcb_test \
  cargo test -p es-dcb-pg --test conformance
TEST_DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5433/es_dcb_test \
  cargo run --release --example bench -p es-dcb-pg
cargo test -p es-dcb-sqlite
cargo run --release --example bench -p es-dcb-sqlite
```

## Architecture Invariants

- **Canonical SQL core (`sql/*.sql`)**: PostgreSQL `events` table is 100% schema-compatible with `es-dcb-library` (TS). All DCB concurrency logic (`dcb_load`, `dcb_stream`, `dcb_append`) lives in PL/pgSQL so loads and conditional appends complete in **one** DB round-trip and work identically across languages. SQLite uses its own DDL in `crates/es-dcb-sqlite/sql/` (not schema-compatible with Postgres).
- **64-bit deterministic advisory locks**: `dcb_append` sorts the union of condition + event lock keys (`tag:<t>`, `type:<T>`, `all`) using `COLLATE "C"` and acquires `pg_advisory_xact_lock[_shared](hashtextextended(key, 0))`. SQLite serializes writers with `BEGIN IMMEDIATE` instead.
- **Native transaction participation**: Use `PostgresEventStore::append_in_tx(&mut tx, ...)` or `SqliteEventStore::append_in_tx` (start SQLite with `begin_immediate()`; a DCB error rolls back to a savepoint and leaves caller writes in place). Never monkey-patch pools.
- **Strict workspace lints**: `unsafe_code = "forbid"`, `clippy::unwrap_used = "deny"`, `clippy::expect_used = "deny"`, `clippy::panic = "deny"`. Keep library code boring, explicit, and owned-data friendly.
