//! Electric utility outage scrapers. Each utility is normalized into a [`Snapshot`]
//! (statewide totals + per-county + per-municipality stats) and stored as one row
//! per scrape in the `{prefix}outages` table.

mod ifactor;
mod kubra;
mod nisc;

use std::time::Duration;

use anyhow::Result;
use reqwest::Client;
use serde_json::{json, Value};
use tokio::sync::{mpsc, watch};
use tracing::{debug, error, info};

use crate::clickhouse::Batch;
use crate::config::Config;
use crate::util::{now_ts, sleep_or_shutdown};

/// Outage stats for one county or municipality
#[derive(Debug, Clone, Default)]
pub struct Area {
    pub name: String,
    /// Parent county (municipalities only)
    pub county: String,
    pub outage_count: Option<u32>,
    pub affected: u32,
    pub served: u32,
    pub affected_percent: f32,
    /// Estimated time of restoration (unix seconds)
    pub etr: Option<i64>,
    pub etr_confidence: Option<String>,
}

/// One scrape of one utility's New Jersey service territory
#[derive(Debug, Clone)]
pub struct Snapshot {
    pub utility: &'static str,
    pub total_outage_count: Option<u32>,
    pub total_affected: u32,
    pub total_served: u32,
    pub total_affected_percent: f32,
    pub counties: Vec<Area>,
    pub municipalities: Vec<Area>,
    pub time: i64,
}

impl Snapshot {
    /// JSONEachRow row for the `outages` table (Nested columns use dotted keys)
    pub fn to_row(&self) -> Value {
        let c = &self.counties;
        let m = &self.municipalities;
        json!({
            "utility": self.utility,
            "total_outage_count": self.total_outage_count,
            "total_affected_count": self.total_affected,
            "total_served_count": self.total_served,
            "total_affected_percent": self.total_affected_percent,
            "county.name": c.iter().map(|a| &a.name).collect::<Vec<_>>(),
            "county.outage_count": c.iter().map(|a| a.outage_count).collect::<Vec<_>>(),
            "county.affected_count": c.iter().map(|a| a.affected).collect::<Vec<_>>(),
            "county.served_count": c.iter().map(|a| a.served).collect::<Vec<_>>(),
            "county.affected_percent": c.iter().map(|a| a.affected_percent).collect::<Vec<_>>(),
            "county.etr_time": c.iter().map(|a| a.etr).collect::<Vec<_>>(),
            "county.etr_confidence": c.iter().map(|a| &a.etr_confidence).collect::<Vec<_>>(),
            "municipality.name": m.iter().map(|a| &a.name).collect::<Vec<_>>(),
            "municipality.county_name": m.iter().map(|a| &a.county).collect::<Vec<_>>(),
            "municipality.outage_count": m.iter().map(|a| a.outage_count).collect::<Vec<_>>(),
            "municipality.affected_count": m.iter().map(|a| a.affected).collect::<Vec<_>>(),
            "municipality.served_count": m.iter().map(|a| a.served).collect::<Vec<_>>(),
            "municipality.affected_percent": m.iter().map(|a| a.affected_percent).collect::<Vec<_>>(),
            "municipality.etr_time": m.iter().map(|a| a.etr).collect::<Vec<_>>(),
            "municipality.etr_confidence": m.iter().map(|a| &a.etr_confidence).collect::<Vec<_>>(),
            "time": self.time,
        })
    }
}

/// Supported New Jersey electric distribution companies
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Utility {
    /// Public Service Electric & Gas (NJ only)
    Pseg,
    /// Jersey Central Power & Light (FirstEnergy, NJ only)
    Jcpl,
    /// Atlantic City Electric (Exelon, NJ only)
    Ace,
    /// Rockland Electric Company (Orange & Rockland's NJ utility)
    Reco,
    /// Sussex Rural Electric Cooperative (NJ, plus a few NY towns that are filtered out)
    Srec,
}

impl Utility {
    pub const ALL: [Utility; 5] = [
        Utility::Pseg,
        Utility::Jcpl,
        Utility::Ace,
        Utility::Reco,
        Utility::Srec,
    ];

    pub fn code(self) -> &'static str {
        match self {
            Utility::Pseg => "PSEG",
            Utility::Jcpl => "JCPL",
            Utility::Ace => "ACE",
            Utility::Reco => "RECO",
            Utility::Srec => "SREC",
        }
    }

    pub fn parse(s: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|u| u.code().eq_ignore_ascii_case(s.trim()))
    }

    pub async fn scrape(self, http: &Client, cfg: &Config) -> Result<Snapshot> {
        match self {
            Utility::Pseg => kubra::scrape(http, self, &kubra::PSEG).await,
            Utility::Jcpl => kubra::scrape(http, self, &kubra::JCPL).await,
            Utility::Ace => kubra::scrape(http, self, &kubra::ACE).await,
            Utility::Reco => ifactor::scrape_reco(http).await,
            Utility::Srec => nisc::scrape_srec(http, &cfg.srec_exclude).await,
        }
    }
}

/// Scrape loop for one utility
pub async fn run(
    utility: Utility,
    http: Client,
    cfg: Config,
    tx: mpsc::Sender<Batch>,
    mut shutdown: watch::Receiver<bool>,
) {
    let interval = Duration::from_secs(cfg.outage_interval);
    let table = cfg.table("outages");
    info!(
        "Scraping {} outages every {}s into {}",
        utility.code(),
        interval.as_secs(),
        table
    );
    loop {
        let started = now_ts();
        match utility.scrape(&http, &cfg).await {
            Ok(mut snap) => {
                snap.time = started;
                debug!(
                    "{}: {} of {} customers out ({} counties, {} municipalities)",
                    utility.code(),
                    snap.total_affected,
                    snap.total_served,
                    snap.counties.len(),
                    snap.municipalities.len()
                );
                let batch = Batch {
                    table: table.clone(),
                    rows: vec![snap.to_row()],
                    what: format!("{} outages", utility.code()),
                };
                if tx.send(batch).await.is_err() {
                    return;
                }
            }
            Err(e) => error!("Failed to scrape {} outages: {:#}", utility.code(), e),
        }
        if cfg.once || !sleep_or_shutdown(interval, &mut shutdown).await {
            return;
        }
    }
}

/// Aggregate municipalities into counties (for sources without county-level data)
pub(crate) fn counties_from_munis(munis: &[Area]) -> Vec<Area> {
    // Preserve first-seen county order
    let mut names: Vec<&str> = Vec::new();
    for m in munis {
        if !names.contains(&m.county.as_str()) {
            names.push(&m.county);
        }
    }
    names
        .into_iter()
        .map(|name| {
            let members: Vec<&Area> = munis.iter().filter(|m| m.county == name).collect();
            let affected = members.iter().map(|m| m.affected).sum();
            let served = members.iter().map(|m| m.served).sum();
            Area {
                name: name.to_string(),
                county: String::new(),
                // Only known if every municipality reports it
                outage_count: members.iter().map(|m| m.outage_count).sum(),
                affected,
                served,
                affected_percent: crate::util::percent(affected, served),
                // County is restored when its last municipality is
                etr: members.iter().filter_map(|m| m.etr).max(),
                etr_confidence: None,
            }
        })
        .collect()
}
