#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

//! Operational benchmark mirroring `es-dcb-library/.docs/benchmarks.md`.
//!
//! Run with:
//!   TEST_DATABASE_URL=postgres://postgres:postgres@127.0.0.1:5433/es_dcb_test \
//!   cargo run --release --example bench -p es-dcb-pg

use es_dcb_pg::{
    AppendCondition, DcbError, DcbStore, NewEvent, PostgresEventStore, Query, StreamCursor,
    StreamOptions,
};
use serde_json::json;
use sqlx::postgres::PgPoolOptions;
use std::sync::Arc;
use std::time::Instant;
use tokio::sync::Barrier;

fn percentile(sorted: &[f64], p: f64) -> f64 {
    if sorted.is_empty() {
        return 0.0;
    }
    let idx = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[idx.min(sorted.len() - 1)]
}

fn summarize(label: &str, latencies_ms: &mut [f64], total_elapsed_s: f64) {
    latencies_ms.sort_by(|a, b| a.total_cmp(b));
    let n = latencies_ms.len();
    let mean = latencies_ms.iter().sum::<f64>() / n.max(1) as f64;
    let p50 = percentile(latencies_ms, 0.50);
    let p95 = percentile(latencies_ms, 0.95);
    let p99 = percentile(latencies_ms, 0.99);
    let throughput = n as f64 / total_elapsed_s;
    println!(
        "| {label:<50} | {n:>5} | {p50:>7.2} | {p95:>7.2} | {p99:>7.2} | {mean:>7.2} | {throughput:>9.0}/s |"
    );
}

#[tokio::main]
async fn main() {
    let url = std::env::var("TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://postgres:postgres@127.0.0.1:5433/es_dcb_test".to_string());

    let pool = PgPoolOptions::new()
        .max_connections(20)
        .connect(&url)
        .await
        .expect("connect to postgres");

    let store = Arc::new(PostgresEventStore::new(pool.clone()));
    store.initialize_schema().await.expect("init schema");
    sqlx::query("TRUNCATE TABLE events RESTART IDENTITY")
        .execute(&pool)
        .await
        .expect("truncate events");

    println!(
        "| {:<50} | {:>5} | {:>7} | {:>7} | {:>7} | {:>7} | {:>11} |",
        "Scenario", "n", "p50 ms", "p95 ms", "p99 ms", "mean ms", "throughput"
    );
    println!(
        "|{}|{}|{}|{}|{}|{}|{}|",
        "-".repeat(52),
        "-".repeat(7),
        "-".repeat(9),
        "-".repeat(9),
        "-".repeat(9),
        "-".repeat(9),
        "-".repeat(13)
    );

    // 1. Unconditional sequential append (n = 400)
    let mut lats = Vec::with_capacity(400);
    let t_all = Instant::now();
    for i in 0..400 {
        let t = Instant::now();
        store
            .append(
                &[NewEvent::new(
                    "BenchUncond",
                    json!({"i": i}),
                    ["bench:uncond"],
                )],
                None,
            )
            .await
            .unwrap();
        lats.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    summarize(
        "Unconditional sequential append",
        &mut lats,
        t_all.elapsed().as_secs_f64(),
    );

    // 2. Conditional sequential append (load + append, same stream, n = 200)
    let cond_q = Query::types_and_tags(["BenchCond"], ["bench:cond"]);
    let mut lats = Vec::with_capacity(200);
    let t_all = Instant::now();
    for i in 0..200 {
        let t = Instant::now();
        let loaded = store.load(&cond_q).await.unwrap();
        store
            .append(
                &[NewEvent::new("BenchCond", json!({"i": i}), ["bench:cond"])],
                Some(&AppendCondition::after(cond_q.clone(), loaded.position)),
            )
            .await
            .unwrap();
        lats.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    summarize(
        "Conditional sequential append (load + append)",
        &mut lats,
        t_all.elapsed().as_secs_f64(),
    );

    // 3. High-contention conditional append (8 writers x 5 rounds = 40 attempts)
    let race_q = Query::types_and_tags(["BenchRace"], ["bench:race"]);
    let mut lats = Vec::with_capacity(40);
    let mut wins = 0usize;
    let mut conflicts = 0usize;
    let t_all = Instant::now();
    for round in 0..5 {
        let loaded = store.load(&race_q).await.unwrap();
        let barrier = Arc::new(Barrier::new(8));
        let mut handles = Vec::new();
        for w in 0..8 {
            let store = Arc::clone(&store);
            let race_q = race_q.clone();
            let pos = loaded.position.clone();
            let barrier = Arc::clone(&barrier);
            handles.push(tokio::spawn(async move {
                barrier.wait().await;
                let t = Instant::now();
                let res = store
                    .append(
                        &[NewEvent::new(
                            "BenchRace",
                            json!({"r": round, "w": w}),
                            ["bench:race"],
                        )],
                        Some(&AppendCondition::after(race_q, pos)),
                    )
                    .await;
                (res, t.elapsed().as_secs_f64() * 1000.0)
            }));
        }
        for h in handles {
            let (res, ms) = h.await.unwrap();
            lats.push(ms);
            match res {
                Ok(_) => wins += 1,
                Err(DcbError::Concurrency { .. }) => conflicts += 1,
                Err(e) => panic!("unexpected bench error: {e}"),
            }
        }
    }
    summarize(
        "High-contention conditional (8 writers x 5)",
        &mut lats,
        t_all.elapsed().as_secs_f64(),
    );
    eprintln!("High-contention outcome: {wins} wins / {conflicts} conflicts");

    // Seed 2000 events in one batch for load & stream benchmarks
    let batch: Vec<NewEvent> = (0..2000)
        .map(|i| {
            NewEvent::new(
                "Hist",
                json!({"seq": i, "payload": "sample"}),
                ["bench:hist"],
            )
        })
        .collect();
    let t_batch = Instant::now();
    store.append(&batch, None).await.unwrap();
    let batch_ms = t_batch.elapsed().as_secs_f64() * 1000.0;
    println!(
        "| {:<50} | {:>5} | {:>7} | {:>7} | {:>7} | {:>7.2} | {:>9.0}/s |",
        "Single batch append (2000 events)",
        2000,
        "—",
        "—",
        "—",
        batch_ms,
        2000.0 / (batch_ms / 1000.0)
    );

    // 4. load() of 2000 events (average over 5 runs)
    let hist_q = Query::types_and_tags(["Hist"], ["bench:hist"]);
    let mut load_ms = Vec::new();
    for _ in 0..5 {
        let t = Instant::now();
        let res = store.load(&hist_q).await.unwrap();
        assert_eq!(res.events.len(), 2000);
        load_ms.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let mean_load = load_ms.iter().sum::<f64>() / load_ms.len() as f64;
    println!(
        "| {:<50} | {:>5} | {:>7} | {:>7} | {:>7} | {:>7.2} | {:>9.0}/s |",
        "load() of 2000 events",
        2000,
        "—",
        "—",
        "—",
        mean_load,
        2000.0 / (mean_load / 1000.0)
    );

    // 5. Keyset stream of 2000 events (batchSize = 200)
    let mut stream_ms = Vec::new();
    for _ in 0..5 {
        let t = Instant::now();
        let mut cursor = StreamCursor::origin();
        let mut count = 0usize;
        loop {
            let page = store
                .read_batch(
                    &hist_q,
                    &StreamOptions {
                        after_cursor: cursor.clone(),
                        batch_size: 200,
                    },
                )
                .await
                .unwrap();
            if page.is_empty() {
                break;
            }
            count += page.len();
            cursor = page.last().unwrap().cursor();
        }
        assert_eq!(count, 2000);
        stream_ms.push(t.elapsed().as_secs_f64() * 1000.0);
    }
    let mean_stream = stream_ms.iter().sum::<f64>() / stream_ms.len() as f64;
    println!(
        "| {:<50} | {:>5} | {:>7} | {:>7} | {:>7} | {:>7.2} | {:>9.0}/s |",
        "stream() of 2000 events (batch 200)",
        2000,
        "—",
        "—",
        "—",
        mean_stream,
        2000.0 / (mean_stream / 1000.0)
    );
}
