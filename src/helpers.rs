//! Plumbing for the benchmark: env parsing, connections, account seeding, the
//! prepared-statement deduction transaction, and metric collection. `main.rs`
//! keeps only the benchmark loop and reporting.

use std::env;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use tokio_postgres::types::ToSql;
use tokio_postgres::{Client, NoTls, Statement};
use uuid::Uuid;

// A fixed plan row so seeding is idempotent across runs.
const PLAN_ID: &str = "22222222-2222-2222-2222-222222222222";

// ---------------------------------------------------------------- env + connect

/// Read an unsigned env var, falling back to `default` if unset or unparsable.
pub fn envn(key: &str, default: u64) -> u64 {
    env::var(key).ok().and_then(|v| v.parse().ok()).unwrap_or(default)
}

/// Open one connection (its own backend), driving the protocol task in the background.
pub async fn connect() -> Client {
    let url = env::var("DATABASE_URL")
        .unwrap_or_else(|_| "host=localhost port=9999 user=ledger password=ledger dbname=ledger".into());
    let (client, conn) = tokio_postgres::connect(&url, NoTls).await.expect("connect");
    tokio::spawn(async move { let _ = conn.await; });
    client
}

// ---------------------------------------------------------------------- seeding

/// Seed the accounts for a profile: one hot account, or `customers` spread accounts.
pub async fn seed_accounts(profile: &str, customers: u64) -> Vec<Uuid> {
    let c = connect().await;
    let plan = ensure_plan(&c).await;
    if profile == "hot" {
        vec![seed_one(&c, "bench-hot@example.com", plan, 1_000_000_000_000).await]
    } else {
        let mut ids = Vec::with_capacity(customers as usize);
        for i in 0..customers {
            ids.push(seed_one(&c, &format!("bench-spread-{i}@example.com"), plan, 1_000_000_000).await);
        }
        ids
    }
}

async fn ensure_plan(c: &Client) -> Uuid {
    let pid = Uuid::parse_str(PLAN_ID).unwrap();
    c.execute(
        "INSERT INTO plans(id, name, overage_allowed) VALUES($1,'bench',true)
         ON CONFLICT (id) DO NOTHING",
        &[&pid],
    )
    .await
    .unwrap();
    pid
}

/// Give a customer the article's shape: a plan (joined into the locked read), two
/// credit-grant buckets, and a rollover bucket in its own table. Big balances so a
/// run never drains -- we're measuring contention, not exhaustion.
async fn seed_one(c: &Client, email: &str, plan: Uuid, balance: i64) -> Uuid {
    let id: Uuid = c
        .query_one(
            "INSERT INTO customers(email) VALUES($1)
             ON CONFLICT(email) DO UPDATE SET email = EXCLUDED.email RETURNING id",
            &[&email],
        )
        .await
        .unwrap()
        .get(0);
    c.execute("UPDATE customers SET plan_id=$2 WHERE id=$1", &[&id, &plan]).await.unwrap();
    c.execute("DELETE FROM ledger WHERE customer_id=$1", &[&id]).await.unwrap();
    c.execute("DELETE FROM holds WHERE customer_id=$1", &[&id]).await.unwrap();
    c.execute("DELETE FROM credit_grants WHERE customer_id=$1", &[&id]).await.unwrap();
    c.execute("DELETE FROM rollover_grants WHERE customer_id=$1", &[&id]).await.unwrap();
    c.execute(
        "INSERT INTO credit_grants(customer_id,source,balance,granted_amount,priority) VALUES
            ($1,'monthly',$2,$2,0),
            ($1,'topup',  $2,$2,1)",
        &[&id, &balance],
    )
    .await
    .unwrap();
    c.execute(
        "INSERT INTO rollover_grants(customer_id,balance,priority) VALUES($1,$2,2)",
        &[&id, &balance],
    )
    .await
    .unwrap();
    id
}

// -------------------------------------------------------- deduction transaction

/// Prepared statements for one deduction transaction.
pub struct Stmts {
    sel_grants: Statement, // locked read of credit grants, JOINed to plan config
    sel_roll: Statement,   // locked read of the rollover balances (second table)
    upd_grant: Statement,
    upd_roll: Statement,
    ins_ledger: Statement,
}

pub async fn prepare(c: &Client) -> Stmts {
    Stmts {
        // The join: credit_grants x customers x plans, locking only the grant rows.
        sel_grants: c
            .prepare(
                "SELECT g.id, g.balance, g.priority
                 FROM credit_grants g
                 JOIN customers c ON c.id = g.customer_id
                 JOIN plans p     ON p.id = c.plan_id
                 WHERE g.customer_id = $1 AND g.balance > 0
                   AND (g.expires_at IS NULL OR g.expires_at > now())
                 ORDER BY g.priority
                 FOR UPDATE OF g",
            )
            .await
            .unwrap(),
        sel_roll: c
            .prepare(
                "SELECT id, balance, priority
                 FROM rollover_grants
                 WHERE customer_id = $1 AND balance > 0
                   AND (expires_at IS NULL OR expires_at > now())
                 ORDER BY priority
                 FOR UPDATE",
            )
            .await
            .unwrap(),
        upd_grant: c.prepare("UPDATE credit_grants  SET balance = balance - $1 WHERE id = $2").await.unwrap(),
        upd_roll:  c.prepare("UPDATE rollover_grants SET balance = balance - $1 WHERE id = $2").await.unwrap(),
        ins_ledger: c.prepare("INSERT INTO ledger(customer_id, grant_id, amount, reason) VALUES($1,$2,$3,'bench')").await.unwrap(),
    }
}

/// One deduction the way the article describes: a single client-driven transaction
/// that locks the balance rows across two tables, debits BOTH, writes the ledger,
/// and commits -- so the row lock is held across every round-trip.
///
/// It's a dual-source charge (the article's "seat balance first, then org pool"):
/// `amount` waterfalls across the seat's `credit_grants` buckets, and `amount` is
/// also drawn from the `rollover_grants` pool. Every transaction therefore writes
/// both tables. Balances are seeded huge so neither drains over a run -- we're
/// measuring the multi-table locked write, not exhaustion.
///
/// Returns `true` if the seat side was fully covered.
pub async fn deduct_txn(c: &mut Client, id: Uuid, amount: i64, s: &Stmts) -> Result<bool, tokio_postgres::Error> {
    let txn = c.transaction().await?;

    // The two locked reads are independent -> issue them concurrently (pipelined on
    // the connection) so we pay one round-trip under the lock instead of two.
    let read_params: [&(dyn ToSql + Sync); 1] = [&id];
    let (grows, rrows) = tokio::try_join!(
        txn.query(&s.sel_grants, &read_params),
        txn.query(&s.sel_roll, &read_params),
    )?;

    // Seat side: waterfall `amount` across the credit-grant buckets (priority order).
    let mut remaining = amount;
    for r in &grows {
        if remaining <= 0 { break; }
        let bid: Uuid = r.get(0);
        let bal: i64 = r.get(1);
        let take = bal.min(remaining);
        let neg = -take;
        // The bucket UPDATE and the ledger INSERT are independent -> pipeline them.
        let upd_params: [&(dyn ToSql + Sync); 2] = [&take, &bid];
        let ins_params: [&(dyn ToSql + Sync); 3] = [&id, &Some(bid), &neg];
        tokio::try_join!(
            txn.execute(&s.upd_grant, &upd_params),
            txn.execute(&s.ins_ledger, &ins_params),
        )?;
        remaining -= take;
    }
    let covered = remaining <= 0;

    // Pool side: draw `amount` from the org rollover pool (the second table), so the
    // transaction writes rollover_grants too. grant_id NULL marks a pool debit.
    if let Some(r) = rrows.first() {
        let rid: Uuid = r.get(0);
        let neg = -amount;
        let upd_params: [&(dyn ToSql + Sync); 2] = [&amount, &rid];
        let ins_params: [&(dyn ToSql + Sync); 3] = [&id, &None::<Uuid>, &neg];
        tokio::try_join!(
            txn.execute(&s.upd_roll, &upd_params),
            txn.execute(&s.ins_ledger, &ins_params),
        )?;
    }

    txn.commit().await?;
    Ok(covered)
}

// ---------------------------------------------------------------------- metrics

/// Shared tallies across all workers. Counters are per-op atomics; latencies are
/// buffered per-worker and merged once at the end to keep the hot loop off the mutex.
pub struct Metrics {
    ok: AtomicU64,
    denied: AtomicU64,
    errs: AtomicU64,
    lat_us: Mutex<Vec<u64>>,
}

impl Metrics {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            ok: AtomicU64::new(0),
            denied: AtomicU64::new(0),
            errs: AtomicU64::new(0),
            lat_us: Mutex::new(Vec::new()),
        })
    }

    /// Tally one deduction outcome: covered / not covered / errored.
    pub fn record(&self, outcome: &Result<bool, tokio_postgres::Error>) {
        let counter = match outcome {
            Ok(true) => &self.ok,
            Ok(false) => &self.denied,
            Err(_) => &self.errs,
        };
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// Fold a worker's local latency samples (microseconds) into the shared buffer.
    pub fn merge_latencies(&self, mut local: Vec<u64>) {
        self.lat_us.lock().unwrap().append(&mut local);
    }

    /// Collapse everything into a printable summary over `elapsed` seconds.
    pub fn summary(&self, elapsed: f64) -> Summary {
        let mut lat = std::mem::take(&mut *self.lat_us.lock().unwrap());
        lat.sort_unstable();
        Summary {
            ok: self.ok.load(Ordering::Relaxed),
            denied: self.denied.load(Ordering::Relaxed),
            errs: self.errs.load(Ordering::Relaxed),
            elapsed,
            p50_us: percentile(&lat, 0.50),
            p99_us: percentile(&lat, 0.99),
            max_us: lat.last().copied().unwrap_or(0),
        }
    }
}

/// A finished profile's numbers. Latencies are in microseconds.
pub struct Summary {
    pub ok: u64,
    pub denied: u64,
    pub errs: u64,
    pub elapsed: f64,
    pub p50_us: u64,
    pub p99_us: u64,
    pub max_us: u64,
}

impl Summary {
    pub fn throughput(&self) -> f64 {
        self.ok as f64 / self.elapsed
    }
}

/// Nearest-rank percentile over a pre-sorted slice.
fn percentile(sorted: &[u64], p: f64) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let i = ((sorted.len() as f64 - 1.0) * p).round() as usize;
    sorted[i]
}
