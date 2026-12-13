//! PJM Interconnection (regional grid operator) statistics for New Jersey,
//! from the Data Miner 2 API (https://dataminer2.pjm.com).
//!
//! New Jersey is covered by four PJM transmission zones, one per investor-owned
//! utility: AE (Atlantic City Electric), JC (JCP&L), PS (PSE&G) and RECO
//! (Rockland Electric). Feeds collected:
//!
//! | Table              | PJM feed                     | Resolution | Contents                                   |
//! |--------------------|------------------------------|------------|--------------------------------------------|
//! | pjm_load           | inst_load                    | 5 min      | Load (demand) per NJ zone                  |
//! | pjm_lmp            | rt_unverified_fivemin_lmps   | 5 min      | Real-time zonal electricity price          |
//! | pjm_tie_flows      | five_min_tie_flows           | 5 min      | NJ-sited merchant ties into New York       |
//! | pjm_interchange    | state_net_interchange        | hourly     | NJ net export/import, est. load/generation |
//! | pjm_load_forecast  | load_frcstd_7_day            | ~30 min    | 7-day hourly load forecast per NJ zone     |

use std::collections::HashMap;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use chrono::TimeZone;
use chrono_tz::America::New_York;
use reqwest::{Client, StatusCode};
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info, warn};

use crate::clickhouse::{Batch, ClickHouse};
use crate::config::Config;
use crate::util::{now_ts, num, parse_pjm_utc, sleep_or_shutdown};

const API_BASE: &str = "https://api.pjm.com/api/v1";
const SETTINGS_URL: &str = "https://dataminer2.pjm.com/config/settings.json";
const PAGE_SIZE: usize = 10_000;

/// inst_load area -> zone code (zone codes match the outages table's utility codes)
const LOAD_AREAS: [(&str, &str); 4] = [("AE", "ACE"), ("JC", "JCPL"), ("PS", "PSEG"), ("RECO", "RECO")];
/// Zonal pricing node id -> zone code
const LMP_PNODES: [(i64, &str); 4] = [(51291, "ACE"), (51295, "JCPL"), (51301, "PSEG"), (7633629, "RECO")];
/// load_frcstd_7_day forecast area -> zone code
const FORECAST_AREAS: [(&str, &str); 4] = [
    ("AE/MIDATL", "ACE"),
    ("JCP&L/MIDATL", "JCPL"),
    ("PSE&G/MIDATL", "PSEG"),
    ("RECO/MIDATL", "RECO"),
];
const ZONES: [&str; 4] = ["ACE", "JCPL", "PSEG", "RECO"];
const STATE: &str = "NJ";

#[derive(Clone, Copy, PartialEq, Eq, Hash, Debug)]
enum Feed {
    Load,
    Lmp,
    Ties,
    Interchange,
    Forecast,
}

impl Feed {
    fn table(self) -> &'static str {
        match self {
            Feed::Load => "pjm_load",
            Feed::Lmp => "pjm_lmp",
            Feed::Ties => "pjm_tie_flows",
            Feed::Interchange => "pjm_interchange",
            Feed::Forecast => "pjm_load_forecast",
        }
    }
    /// (key column, time column) used to resume from ClickHouse
    fn resume_cols(self) -> (&'static str, &'static str) {
        match self {
            Feed::Load | Feed::Lmp => ("zone", "time"),
            Feed::Ties => ("tie", "time"),
            Feed::Interchange => ("state", "time"),
            Feed::Forecast => ("zone", "evaluated_at"),
        }
    }
    const ALL: [Feed; 5] = [Feed::Load, Feed::Lmp, Feed::Ties, Feed::Interchange, Feed::Forecast];
}

pub struct Pjm {
    http: Client,
    cfg: Config,
    tx: mpsc::Sender<Batch>,
    key: Option<String>,
    last_request: Option<Instant>,
    /// Latest timestamp already stored per (feed, key)
    last: HashMap<(Feed, String), i64>,
}

/// "MM/DD/YYYY HH:MMtoMM/DD/YYYY HH:MM" in Eastern Prevailing Time
fn ept_range(from: i64, to: i64) -> String {
    let f = |ts: i64| {
        New_York
            .timestamp_opt(ts, 0)
            .single()
            .map(|d| d.format("%m/%d/%Y %H:%M").to_string())
            .unwrap_or_default()
    };
    format!("{}to{}", f(from), f(to))
}

fn f64_field(item: &Value, field: &str) -> Option<f64> {
    num(&item[field])
}

impl Pjm {
    pub fn new(http: Client, cfg: Config, tx: mpsc::Sender<Batch>) -> Self {
        Self {
            key: cfg.pjm_api_key.clone().filter(|k| !k.trim().is_empty()),
            http,
            cfg,
            tx,
            last_request: None,
            last: HashMap::new(),
        }
    }

    /// Load the newest stored timestamps so restarts resume (and backfill gaps)
    pub async fn resume_from(&mut self, ch: &ClickHouse) {
        for feed in Feed::ALL {
            let (k, t) = feed.resume_cols();
            let table = self.cfg.table(feed.table());
            match ch.max_times(&table, k, t).await {
                Ok(rows) => {
                    for (key, ts) in rows {
                        if ts > 0 {
                            self.last.insert((feed, key), ts);
                        }
                    }
                }
                Err(e) => warn!("Could not read latest {} timestamps: {:#}", table, e),
            }
        }
        debug!("PJM resume state: {:?}", self.last);
    }

    async fn api_key(&mut self) -> Result<String> {
        if let Some(k) = &self.key {
            return Ok(k.clone());
        }
        let settings: Value = self
            .http
            .get(SETTINGS_URL)
            .send()
            .await?
            .error_for_status()?
            .json()
            .await?;
        let key = settings["subscriptionKey"]
            .as_str()
            .context("Data Miner settings.json has no subscriptionKey")?
            .to_string();
        info!("Using public PJM Data Miner 2 API key");
        self.key = Some(key.clone());
        Ok(key)
    }

    /// Space requests out to respect PJM's per-minute connection limit
    async fn throttle(&mut self) {
        let min = Duration::from_secs(self.cfg.pjm_min_request_interval);
        if let Some(last) = self.last_request {
            let elapsed = last.elapsed();
            if elapsed < min {
                tokio::time::sleep(min - elapsed).await;
            }
        }
        self.last_request = Some(Instant::now());
    }

    async fn request(&mut self, feed: &str, params: &[(String, String)]) -> Result<Value> {
        for attempt in 1..=3 {
            self.throttle().await;
            let key = self.api_key().await?;
            let resp = self
                .http
                .get(format!("{API_BASE}/{feed}"))
                .query(params)
                .header("Ocp-Apim-Subscription-Key", key)
                .send()
                .await
                .with_context(|| format!("PJM {feed} request failed"))?;
            let status = resp.status();
            match status {
                s if s.is_success() => return Ok(resp.json().await?),
                StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN
                    if self.cfg.pjm_api_key.is_none() && attempt < 3 =>
                {
                    warn!("PJM rejected the API key (HTTP {status}), refreshing it");
                    self.key = None;
                }
                StatusCode::TOO_MANY_REQUESTS if attempt < 3 => {
                    warn!("PJM rate limit hit, waiting 60s");
                    tokio::time::sleep(Duration::from_secs(60)).await;
                }
                _ => {
                    let body = resp.text().await.unwrap_or_default();
                    bail!("PJM {feed}: HTTP {status}: {}", body.chars().take(300).collect::<String>());
                }
            }
        }
        bail!("PJM {feed}: giving up after 3 attempts")
    }

    /// Fetch every row of a feed matching `filters`, following pagination
    async fn feed(&mut self, feed: &str, filters: &[(&str, String)]) -> Result<Vec<Value>> {
        let mut out = Vec::new();
        let mut start = 1;
        loop {
            let mut params: Vec<(String, String)> =
                filters.iter().map(|(k, v)| (k.to_string(), v.clone())).collect();
            params.push(("rowCount".into(), PAGE_SIZE.to_string()));
            params.push(("startRow".into(), start.to_string()));
            let resp = self.request(feed, &params).await?;
            let items = resp["items"]
                .as_array()
                .with_context(|| format!("PJM {feed}: response has no items"))?;
            let n = items.len();
            out.extend(items.iter().cloned());
            let total = resp["totalRows"].as_u64().unwrap_or(0) as usize;
            if n < PAGE_SIZE || out.len() >= total {
                break;
            }
            start += PAGE_SIZE;
        }
        debug!("PJM {feed}: fetched {} rows", out.len());
        Ok(out)
    }

    fn backfill_floor(&self) -> i64 {
        now_ts() - self.cfg.pjm_backfill_hours * 3600
    }

    /// Earliest point any of `keys` needs data from (bounded by the backfill window)
    fn since(&self, feed: Feed, keys: &[String]) -> i64 {
        let floor = self.backfill_floor();
        keys.iter()
            .map(|k| self.last.get(&(feed, k.clone())).copied().unwrap_or(floor))
            .min()
            .unwrap_or(floor)
            .max(floor)
    }

    /// Query window: one extra hour on each side covers DST transitions and late posts
    fn window(&self, feed: Feed, keys: &[String]) -> String {
        ept_range(self.since(feed, keys) - 3600, now_ts() + 3600)
    }

    fn is_new(&self, feed: Feed, key: &str, ts: i64) -> bool {
        ts > self.last.get(&(feed, key.to_string())).copied().unwrap_or(i64::MIN)
            && ts >= self.backfill_floor()
    }

    async fn emit(&mut self, feed: Feed, rows: Vec<(String, i64, Value)>) -> Result<()> {
        if rows.is_empty() {
            debug!("PJM {:?}: nothing new", feed);
            return Ok(());
        }
        for (key, ts, _) in &rows {
            let e = self.last.entry((feed, key.clone())).or_insert(*ts);
            *e = (*e).max(*ts);
        }
        let batch = Batch {
            table: self.cfg.table(feed.table()),
            what: format!("PJM {:?}", feed),
            rows: rows.into_iter().map(|(_, _, v)| v).collect(),
        };
        debug!("PJM {:?}: {} new rows", feed, batch.rows.len());
        self.tx.send(batch).await.context("insert queue closed")
    }

    fn zone_keys() -> Vec<String> {
        ZONES.iter().map(|z| z.to_string()).collect()
    }

    async fn fetch_load(&mut self, range: String) -> Result<Vec<(String, i64, f64)>> {
        let areas = LOAD_AREAS.map(|(a, _)| a).join(";");
        let items = self
            .feed("inst_load", &[("area", areas), ("datetime_beginning_ept", range)])
            .await?;
        Ok(items
            .iter()
            .filter_map(|i| {
                let area = i["area"].as_str()?;
                let zone = LOAD_AREAS.iter().find(|(a, _)| *a == area)?.1;
                Some((
                    zone.to_string(),
                    parse_pjm_utc(&i["datetime_beginning_utc"])?,
                    f64_field(i, "instantaneous_load")?,
                ))
            })
            .collect())
    }

    async fn poll_load(&mut self) -> Result<()> {
        let range = self.window(Feed::Load, &Self::zone_keys());
        let rows = self
            .fetch_load(range)
            .await?
            .into_iter()
            .filter(|(z, t, _)| self.is_new(Feed::Load, z, *t))
            .map(|(z, t, mw)| {
                let v = json!({"zone": z, "load_mw": mw, "time": t});
                (z, t, v)
            })
            .collect();
        self.emit(Feed::Load, rows).await
    }

    async fn poll_lmp(&mut self) -> Result<()> {
        let range = self.window(Feed::Lmp, &Self::zone_keys());
        let pnodes = LMP_PNODES.map(|(id, _)| id.to_string()).join(";");
        let items = self
            .feed(
                "rt_unverified_fivemin_lmps",
                &[("pnode_id", pnodes), ("datetime_beginning_ept", range)],
            )
            .await?;
        let rows = items
            .iter()
            .filter_map(|i| {
                let id = i["pnode_id"].as_i64()?;
                let zone = LMP_PNODES.iter().find(|(p, _)| *p == id)?.1;
                let t = parse_pjm_utc(&i["datetime_beginning_utc"])?;
                self.is_new(Feed::Lmp, zone, t).then(|| {
                    let v = json!({
                        "zone": zone,
                        "total_lmp": f64_field(i, "total_lmp_rt"),
                        "congestion_price": f64_field(i, "congestion_price_rt"),
                        "marginal_loss_price": f64_field(i, "marginal_loss_price_rt"),
                        "time": t,
                    });
                    (zone.to_string(), t, v)
                })
            })
            .collect();
        self.emit(Feed::Lmp, rows).await
    }

    async fn poll_ties(&mut self) -> Result<()> {
        let ties: Vec<String> = self.cfg.pjm_tie_flows.iter().map(|t| t.trim().to_uppercase()).collect();
        if ties.is_empty() {
            return Ok(());
        }
        let range = self.window(Feed::Ties, &ties);
        // This feed cannot be filtered by tie name server-side
        let items = self
            .feed("five_min_tie_flows", &[("datetime_beginning_ept", range)])
            .await?;
        let rows = items
            .iter()
            .filter_map(|i| {
                let tie = i["tie_flow_name"].as_str()?.trim().to_uppercase();
                if !ties.contains(&tie) {
                    return None;
                }
                let t = parse_pjm_utc(&i["datetime_beginning_utc"])?;
                self.is_new(Feed::Ties, &tie, t).then(|| {
                    let v = json!({
                        "tie": tie,
                        "actual_mw": f64_field(i, "actual_mw"),
                        "scheduled_mw": f64_field(i, "scheduled_mw"),
                        "time": t,
                    });
                    (tie, t, v)
                })
            })
            .collect();
        self.emit(Feed::Ties, rows).await
    }

    /// Hourly NJ net interchange. PJM defines it as in-state generation minus
    /// in-state load (positive = NJ exports, negative = NJ imports), so adding the
    /// hour's average NJ zonal load yields an estimate of in-state generation.
    async fn poll_interchange(&mut self) -> Result<()> {
        let keys = vec![STATE.to_string()];
        let range = self.window(Feed::Interchange, &keys);
        let items = self
            .feed(
                "state_net_interchange",
                &[("state", STATE.to_string()), ("datetime_beginning_ept", range)],
            )
            .await?;
        let mut hours: Vec<(i64, f64)> = items
            .iter()
            .filter_map(|i| {
                Some((
                    parse_pjm_utc(&i["datetime_beginning_utc"])?,
                    f64_field(i, "net_interchange")?,
                ))
            })
            .filter(|(t, _)| self.is_new(Feed::Interchange, STATE, *t))
            .collect();
        if hours.is_empty() {
            return self.emit(Feed::Interchange, Vec::new()).await;
        }
        hours.sort_by_key(|(t, _)| *t);

        // Average 5-minute load per zone for each of those hours
        let (first, last) = (hours[0].0, hours[hours.len() - 1].0);
        let load = match self.fetch_load(ept_range(first - 3600, last + 7200)).await {
            Ok(l) => l,
            Err(e) => {
                warn!("Could not fetch NJ load for generation estimate: {:#}", e);
                Vec::new()
            }
        };
        let mut per_hour: HashMap<(i64, String), (f64, u32)> = HashMap::new();
        for (zone, t, mw) in load {
            let hour = t - t.rem_euclid(3600);
            let e = per_hour.entry((hour, zone)).or_insert((0.0, 0));
            e.0 += mw;
            e.1 += 1;
        }

        let rows = hours
            .into_iter()
            .map(|(t, net)| {
                // Require most of the hour's 12 samples for every zone
                let zone_avgs: Option<Vec<f64>> = ZONES
                    .iter()
                    .map(|z| {
                        per_hour
                            .get(&(t, z.to_string()))
                            .filter(|(_, n)| *n >= 6)
                            .map(|(sum, n)| sum / *n as f64)
                    })
                    .collect();
                let load_mw = zone_avgs.map(|v| v.iter().sum::<f64>());
                let v = json!({
                    "state": STATE,
                    "net_interchange_mw": net,
                    "load_mw": load_mw,
                    "generation_mw": load_mw.map(|l| l + net),
                    "time": t,
                });
                (STATE.to_string(), t, v)
            })
            .collect();
        self.emit(Feed::Interchange, rows).await
    }

    async fn poll_forecast(&mut self) -> Result<()> {
        let areas = FORECAST_AREAS.map(|(a, _)| a).join(";");
        let items = self.feed("load_frcstd_7_day", &[("forecast_area", areas)]).await?;
        let rows = items
            .iter()
            .filter_map(|i| {
                let area = i["forecast_area"].as_str()?;
                let zone = FORECAST_AREAS.iter().find(|(a, _)| *a == area)?.1;
                let evaluated = parse_pjm_utc(&i["evaluated_at_datetime_utc"])?;
                let ft = parse_pjm_utc(&i["forecast_datetime_beginning_utc"])?;
                // Only store each forecast revision once
                let known = self.last.get(&(Feed::Forecast, zone.to_string())).copied();
                (known.is_none_or(|k| evaluated > k)).then(|| {
                    let v = json!({
                        "zone": zone,
                        "forecast_time": ft,
                        "load_mw": f64_field(i, "forecast_load_mw"),
                        "evaluated_at": evaluated,
                    });
                    (zone.to_string(), evaluated, v)
                })
            })
            .collect();
        self.emit(Feed::Forecast, rows).await
    }

    pub async fn run(mut self, mut shutdown: watch::Receiver<bool>) {
        let interval = Duration::from_secs(self.cfg.pjm_interval);
        let forecast_every = self.cfg.pjm_forecast_interval;
        info!(
            "Polling PJM NJ grid data every {}s (forecast every {}s, backfill {}h)",
            interval.as_secs(),
            forecast_every,
            self.cfg.pjm_backfill_hours
        );
        let mut next_forecast = 0i64;
        loop {
            let started = Instant::now();
            let steps: [(Feed, bool); 5] = [
                (Feed::Load, true),
                (Feed::Lmp, true),
                (Feed::Ties, true),
                (Feed::Interchange, true),
                (Feed::Forecast, forecast_every > 0 && now_ts() >= next_forecast),
            ];
            for (feed, due) in steps {
                if !due || *shutdown.borrow() {
                    continue;
                }
                let res = match feed {
                    Feed::Load => self.poll_load().await,
                    Feed::Lmp => self.poll_lmp().await,
                    Feed::Ties => self.poll_ties().await,
                    Feed::Interchange => self.poll_interchange().await,
                    Feed::Forecast => {
                        next_forecast = now_ts() + forecast_every as i64;
                        self.poll_forecast().await
                    }
                };
                if let Err(e) = res {
                    error!("PJM {:?} poll failed: {:#}", feed, e);
                }
            }
            let wait = interval.saturating_sub(started.elapsed()).max(Duration::from_secs(10));
            if self.cfg.once || !sleep_or_shutdown(wait, &mut shutdown).await {
                return;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ept_range_format() {
        // 2026-12-12T01:30:00Z = 2026-12-11 20:30 EST
        assert_eq!(
            ept_range(1_797_039_000, 1_797_039_000 + 3600),
            "12/11/2026 20:30to12/11/2026 21:30"
        );
    }
}
