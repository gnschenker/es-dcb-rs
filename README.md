# es-dcb-rs

Aggregate-less Event Sourcing with **Dynamic Consistency Boundaries (DCB)** in Rust on PostgreSQL, with an optional SQLite backend (`es-dcb-sqlite`) for single-host embedded use.

Designed as an AI-agent-first, compiler-verified successor to [`es-dcb-library`](https://github.com/gnschenker/es-dcb-library). The **PostgreSQL** `events` and `projection_checkpoints` tables remain **100% schema-compatible** with that library. The SQLite schema is separate and not interchangeable with Postgres or the TypeScript tables.

## Key Architectural Upgrades

- **Canonical PostgreSQL SQL/PLpgSQL Core (`sql/`)**:
  - Single-round-trip `dcb_load()` (STABLE single-MVCC-snapshot committed load returning `read_xmin` even on empty streams)
  - Single-round-trip `dcb_append()` (deterministic `COLLATE "C"` sorted **64-bit `hashtextextended`** advisory locks, `EXISTS` condition check with `read_xmin` late-commit hole detection, and single batch `INSERT ... RETURNING`)
  - Zero-downtime schema init (`001_schema.sql` and `003_projections.sql` guard DDL with catalog checks + advisory lock so re-runs acquire **zero** table locks on `events`)
- **Native Transaction Participation (`append_in_tx`)**:
  - Participate atomically in a caller-owned `sqlx::Transaction<'_, Postgres>` for GDPR personal-data vaults or transactional outboxes—no connection-pool monkey-patching.
- **Snapshot-Lag-Aware Retries (`load_after_min_tx`)**:
  - Zero extra queries on normal reads; when a `Concurrency` conflict reports an `actual.tx_id` held back by an unrelated open transaction, `execute_command` waits cleanly for visibility instead of burning retries.
- **Gap-Free `LISTEN/NOTIFY` Projections (`ProjectionManager`)**:
  - Shared `PgListener` started before catch-up, isolated per-projection loops, atomic `BEGIN -> handler(tx, event) -> UPDATE projection_checkpoints -> COMMIT`.
- **Fast Unit Tests (`InMemoryEventStore`)**:
  - Pure Rust `es-dcb-core` crate with zero DB dependencies for sub-millisecond vertical-slice tests.

## Workspace Crates

- `sql/` — Canonical PostgreSQL DDL and PL/pgSQL DCB functions (reusable across Rust, TS, Go, Kotlin, Python)
- `crates/es-dcb-core` — Pure types (`Query`, `StreamCursor`, `NewEvent`, `StoredEvent`, `DcbError`), `DcbStore` trait, `InMemoryEventStore`, `execute_command`
- `crates/es-dcb-pg` — `PostgresEventStore`, `append_in_tx`, `load_after_min_tx`, `ProjectionManager`
- `crates/es-dcb-sqlite` — `SqliteEventStore`, `append_in_tx` (`BEGIN IMMEDIATE` + savepoints), `ProjectionManager` (in-process notify + polling)

## Operational Benchmarks (PostgreSQL 17, Containerized Cloud VM)

Captured via `cargo run --release --example bench -p es-dcb-pg` against `postgres:17-alpine` with default durability (`fsync = on`):

| Scenario | n | p50 (ms) | p95 (ms) | p99 (ms) | mean (ms) | throughput |
|---|---:|---:|---:|---:|---:|---:|
| Unconditional sequential `append` | 400 | 4.30 | 6.18 | 7.64 | 4.55 | 220/s |
| Conditional sequential `append` (`load` + `append`) | 200 | 8.50 | 13.08 | 19.54 | 9.06 | 110/s |
| High-contention conditional (8 writers × 5 rounds) | 40 | 13.67 | 96.29 | 115.23 | 25.41 | 205/s (5 wins / 35 conflicts) |
| Single batch `append` (2,000 events) | 2,000 | — | — | — | 109.37 | 18,287/s |
| `load()` of 2,000 events | 2,000 | — | — | — | 20.72 | 96,514/s |
| `stream()` of 2,000 events (batch 200) | 2,000 | — | — | — | 42.13 | 47,468/s |

## Operational Benchmarks (SQLite, file DB, same scenario list)

Captured via `cargo run --release --example bench -p es-dcb-sqlite` on this Linux cloud VM (rustc 1.101.0). Settings: `SqliteEventStore::connect` defaults — WAL, `synchronous=FULL`, `busy_timeout` 5s, `max_connections` 20. **Not compared to the PostgreSQL numbers above** (different storage, no network, not the same run).

| Scenario | n | p50 (ms) | p95 (ms) | p99 (ms) | mean (ms) | throughput |
|---|---:|---:|---:|---:|---:|---:|
| Unconditional sequential `append` | 400 | 0.76 | 1.75 | 8.31 | 1.09 | 915/s |
| Conditional sequential `append` (`load` + `append`) | 200 | 2.91 | 10.57 | 15.01 | 4.19 | 233/s |
| High-contention conditional (8 writers × 5 rounds) | 40 | 9.66 | 80.35 | 109.28 | 21.26 | 131/s (5 wins / 35 conflicts) |
| Single batch `append` (2,000 events) | 2,000 | — | — | — | 217.72 | 9,186/s |
| `load()` of 2,000 events | 2,000 | — | — | — | 34.73 | 57,590/s |
| `stream()` of 2,000 events (batch 200) | 2,000 | — | — | — | 66.37 | 30,135/s |

## Quick Start

```bash
docker compose up -d --wait
cargo clippy --workspace --all-targets -- -D warnings
cargo test -p es-dcb-core
TEST_DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5433/es_dcb_test \
  cargo test -p es-dcb-pg --test conformance
cargo test -p es-dcb-sqlite
```
