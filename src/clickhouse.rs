//! Minimal ClickHouse HTTP client plus the background insert queue.

use std::time::Duration;

use anyhow::{bail, Context, Result};
use reqwest::Client;
use serde_json::Value;
use tokio::sync::mpsc;
use tracing::{debug, error, info, warn};

#[derive(Clone)]
pub struct ClickHouse {
    http: Client,
    url: String,
    user: String,
    pass: String,
    db: String,
}

/// A set of rows destined for one table
#[derive(Debug)]
pub struct Batch {
    pub table: String,
    pub rows: Vec<Value>,
    /// Short human description used in logs (e.g. "PSEG outages")
    pub what: String,
}

fn ident(s: &str) -> String {
    format!("`{}`", s.replace('`', "\\`"))
}

impl ClickHouse {
    pub fn new(http: Client, url: &str, user: &str, pass: &str, db: &str) -> Self {
        Self {
            http,
            url: url.trim_end_matches('/').to_string(),
            user: user.to_string(),
            pass: pass.to_string(),
            db: db.to_string(),
        }
    }

    async fn post(&self, query: Option<&str>, body: String) -> Result<String> {
        let mut req = self
            .http
            .post(format!("{}/", self.url))
            .header("X-ClickHouse-User", &self.user)
            .header("X-ClickHouse-Key", &self.pass)
            .query(&[("database", self.db.as_str())]);
        if let Some(q) = query {
            req = req.query(&[("query", q)]);
        }
        let resp = req.body(body).send().await.context("ClickHouse request failed")?;
        let status = resp.status();
        let text = resp.text().await.unwrap_or_default();
        if !status.is_success() {
            bail!("ClickHouse returned HTTP {}: {}", status, text.trim());
        }
        Ok(text)
    }

    /// Run a read query and return the raw response body
    pub async fn query(&self, sql: &str) -> Result<String> {
        self.post(None, sql.to_string()).await
    }

    /// Insert rows with JSONEachRow
    pub async fn insert(&self, table: &str, rows: &[Value]) -> Result<()> {
        if rows.is_empty() {
            return Ok(());
        }
        let mut body = String::with_capacity(rows.len() * 256);
        for row in rows {
            body.push_str(&row.to_string());
            body.push('\n');
        }
        let q = format!(
            "INSERT INTO {}.{} FORMAT JSONEachRow",
            ident(&self.db),
            ident(table)
        );
        self.post(Some(&q), body).await.map(|_| ())
    }

    /// `SELECT key, max(time)` helper used to resume incremental PJM feeds.
    /// Returns (key, unix seconds) pairs.
    pub async fn max_times(
        &self,
        table: &str,
        key_col: &str,
        time_col: &str,
    ) -> Result<Vec<(String, i64)>> {
        let sql = format!(
            "SELECT {k}, toUnixTimestamp(max({t})) FROM {db}.{tb} GROUP BY {k} FORMAT TabSeparated",
            k = ident(key_col),
            t = ident(time_col),
            db = ident(&self.db),
            tb = ident(table)
        );
        let text = self.query(&sql).await?;
        Ok(text
            .lines()
            .filter_map(|l| {
                let (k, v) = l.split_once('\t')?;
                Some((k.to_string(), v.trim().parse().ok()?))
            })
            .collect())
    }
}

/// Drains the batch queue into ClickHouse, retrying each batch until it succeeds
/// (like the Python exporters). With `ch == None` (dry run) rows are printed instead.
/// Returns once every sender is dropped and the queue is empty.
pub async fn run_inserter(ch: Option<ClickHouse>, mut rx: mpsc::Receiver<Batch>) {
    while let Some(batch) = rx.recv().await {
        let Some(ch) = &ch else {
            info!("[dry-run] {} -> {} ({} rows)", batch.what, batch.table, batch.rows.len());
            for row in &batch.rows {
                println!("{}", row);
            }
            continue;
        };
        let mut delay = Duration::from_secs(2);
        let mut attempt = 1;
        loop {
            match ch.insert(&batch.table, &batch.rows).await {
                Ok(()) => {
                    debug!(
                        "Inserted {} rows into {} ({})",
                        batch.rows.len(),
                        batch.table,
                        batch.what
                    );
                    break;
                }
                Err(e) => {
                    if attempt == 1 {
                        error!("Insert of {} into {} failed: {:#}", batch.what, batch.table, e);
                    } else {
                        warn!(
                            "Insert of {} into {} failed (attempt {}): {:#}",
                            batch.what, batch.table, attempt, e
                        );
                    }
                    tokio::time::sleep(delay).await;
                    delay = (delay * 2).min(Duration::from_secs(60));
                    attempt += 1;
                }
            }
        }
    }
}
