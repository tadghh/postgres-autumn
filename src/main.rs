// Synchronous-deduction throughput benchmark, reproducing the article's Postgres
// bottleneck: each deduction is a CLIENT-DRIVEN transaction that holds a FOR UPDATE
// row lock across several round-trips and spans multiple tables via a join
// (credit_grants JOIN customers JOIN plans, plus a rollover_grants second table).
//
// The lock is held from the first SELECT until COMMIT, so under contention every
// other worker waits that whole span -- that hold time, not raw network RTT, is
// what caps throughput. FOR UPDATE only.
//
// Two profiles:
//   hot     N workers all hit ONE account -> debits serialize on the same rows
//   spread  N workers spread across many accounts -> locks rarely collide
//
// Env: BENCH_WORKERS (default 32), BENCH_SECS (5), BENCH_CUSTOMERS (2000),
//      BENCH_PROFILES (csv: hot,spread), DATABASE_URL.

mod helpers;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};
use uuid::Uuid;

use helpers::{connect, deduct_txn, envn, prepare, seed_accounts, Metrics, Summary};

#[tokio::main]
async fn main() {
    let workers = envn("BENCH_WORKERS", 32);
    let secs = envn("BENCH_SECS", 5);
    let customers = envn("BENCH_CUSTOMERS", 2000);
    let profiles = std::env::var("BENCH_PROFILES").unwrap_or_else(|_| "hot,spread".into());

    println!("== hot-path deduction benchmark (Postgres direct): identical txn, two contention regimes ==");
    println!("workers={workers}  secs={secs}  customers={customers}  profiles={profiles}");

    for profile in profiles.split(',').map(str::trim).filter(|s| !s.is_empty()) {
        run(profile, workers, secs, customers).await;
    }
}

/// Run one profile: seed its accounts, drive `workers` for `secs`, then report.
async fn run(profile: &str, workers: u64, secs: u64, customers: u64) {
    let accounts = Arc::new(seed_accounts(profile, customers).await);
    let stop = Arc::new(AtomicBool::new(false));
    let metrics = Metrics::new();

    let start = Instant::now();
    let mut handles = Vec::new();
    for w in 0..workers {
        handles.push(tokio::spawn(worker(w, stop.clone(), metrics.clone(), accounts.clone())));
    }

    tokio::time::sleep(Duration::from_secs(secs)).await;
    stop.store(true, Ordering::Relaxed);
    for h in handles {
        let _ = h.await;
    }

    report(profile, workers, accounts.len(), metrics.summary(start.elapsed().as_secs_f64()));
}

/// One worker: its own connection, looping deductions until `stop`, timing each.
async fn worker(w: u64, stop: Arc<AtomicBool>, metrics: Arc<Metrics>, accounts: Arc<Vec<Uuid>>) {
    let mut c = connect().await;
    let stmts = prepare(&c).await;
    let mut latencies = Vec::new();

    let mut n: u64 = 0;
    while !stop.load(Ordering::Relaxed) {
        let id = pick_account(&accounts, w, n);
        let t = Instant::now();
        let outcome = deduct_txn(&mut c, id, 1, &stmts).await;
        metrics.record(&outcome);
        latencies.push(t.elapsed().as_micros() as u64);
        n += 1;
    }

    metrics.merge_latencies(latencies);
}

/// hot: everyone hits accounts[0]; spread: round-robin across accounts.
fn pick_account(accounts: &[Uuid], w: u64, n: u64) -> Uuid {
    if accounts.len() == 1 {
        accounts[0]
    } else {
        accounts[((w + n) as usize) % accounts.len()]
    }
}

fn report(profile: &str, workers: u64, accounts: usize, s: Summary) {
    let regime = if accounts == 1 { "1 contended account" } else { "spread across accounts" };
    let ms = |us: u64| us as f64 / 1000.0;

    println!("\n\x1b[1m[{}]  same hot-path deduction  {} workers  {} account(s) ({})  {:.1}s\x1b[0m",
             profile, workers, accounts, regime, s.elapsed);
    println!("  applied (ok)  : {}", s.ok);
    println!("  denied        : {}", s.denied);
    println!("  errors        : {}", s.errs);
    println!("  \x1b[1mthroughput    : {:.0} deductions/sec\x1b[0m", s.throughput());
    println!("  latency p50   : {:.2} ms", ms(s.p50_us));
    println!("  latency p99   : {:.2} ms", ms(s.p99_us));
    println!("  latency max   : {:.2} ms", ms(s.max_us));
}
