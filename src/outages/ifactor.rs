//! Kubra/iFactor Storm Center 4 maps (Orange & Rockland).
//!
//! O&R serves New York and New Jersey; its NJ subsidiary is Rockland Electric
//! Company (RECO). The map publishes a dedicated NJ county/municipality report:
//! `{base}/metadata.json` -> `{"directory": "..."}` -> `{base}/{directory}/report_nj.json`

use anyhow::{Context, Result};
use reqwest::Client;
use serde_json::Value;

use super::{Area, Snapshot, Utility};
use crate::util::{count, get_json, opt_str, parse_etr, percent};

const ORU_BASE: &str = "https://outagemap.oru.com/resources/data/external/interval_generation_data";

pub async fn scrape_reco(http: &Client) -> Result<Snapshot> {
    // The directory rotates every 15 minutes and old ones are deleted, so a report
    // fetch can race with a rotation (S3 answers 403). Re-read metadata once.
    let mut last_err = None;
    for _ in 0..2 {
        let meta = get_json(http, &format!("{ORU_BASE}/metadata.json")).await?;
        let dir = meta["directory"]
            .as_str()
            .context("metadata.json has no directory")?;
        match get_json(http, &format!("{ORU_BASE}/{dir}/report_nj.json")).await {
            Ok(report) => return parse(&report),
            Err(e) => last_err = Some(e),
        }
    }
    Err(last_err.unwrap())
}

fn area(node: &Value, county: &str) -> Area {
    let affected = count(&node["cust_a"]).unwrap_or(0);
    let served = count(&node["cust_s"]).unwrap_or(0);
    Area {
        name: opt_str(&node["area_name"]).unwrap_or_default().to_uppercase(),
        county: county.to_string(),
        outage_count: count(&node["total_outages"]),
        affected,
        served,
        affected_percent: percent(affected, served),
        etr: node["etr"].as_str().and_then(parse_etr),
        // O&R labels ETRs as Global / Regional / Incident level
        etr_confidence: opt_str(&node["etr_type"]),
    }
}

pub fn parse(report: &Value) -> Result<Snapshot> {
    let top = report["file_data"]["areas"]
        .as_array()
        .context("report_nj.json has no file_data.areas")?;

    // Normally a single unnamed root (all of NJ) containing counties
    let (root, county_nodes): (Option<&Value>, Vec<&Value>) =
        if top.len() == 1 && opt_str(&top[0]["area_name"]).is_none() {
            let counties = top[0]["areas"].as_array().map(|a| a.iter().collect()).unwrap_or_default();
            (Some(&top[0]), counties)
        } else {
            (None, top.iter().collect())
        };

    let mut counties = Vec::new();
    let mut municipalities = Vec::new();
    for c in county_nodes {
        let county = area(c, "");
        if let Some(munis) = c["areas"].as_array() {
            municipalities.extend(munis.iter().map(|m| area(m, &county.name)));
        }
        counties.push(county);
    }

    let total_affected = root
        .and_then(|r| count(&r["cust_a"]))
        .unwrap_or_else(|| counties.iter().map(|c| c.affected).sum());
    let total_served = root
        .and_then(|r| count(&r["cust_s"]))
        .unwrap_or_else(|| counties.iter().map(|c| c.served).sum());
    let total_outage_count = root
        .and_then(|r| count(&r["total_outages"]))
        .or_else(|| counties.iter().map(|c| c.outage_count).sum());

    Ok(Snapshot {
        utility: Utility::Reco.code(),
        total_outage_count,
        total_affected,
        total_served,
        total_affected_percent: percent(total_affected, total_served),
        counties,
        municipalities,
        time: 0,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn nj_report() {
        let r = json!({"file_title": "report_nj", "file_data": {"areas": [
            {"cust_a": {"val": 3}, "cust_s": 74563, "total_outages": 1, "etr": "",
             "areas": [{"area_name": "BERGEN", "cust_a": {"val": 3}, "cust_s": 60821, "total_outages": 1,
                        "etr_type": "Regional", "etr": "12/11/2026 09:00 PM",
                        "areas": [{"area_name": "Mahwah", "cust_a": {"val": 3}, "cust_s": 11350, "total_outages": 1}]}]}
        ]}});
        let s = parse(&r).unwrap();
        assert_eq!((s.total_affected, s.total_served, s.total_outage_count), (3, 74563, Some(1)));
        assert_eq!(s.counties[0].name, "BERGEN");
        assert_eq!(s.counties[0].etr_confidence.as_deref(), Some("Regional"));
        assert!(s.counties[0].etr.is_some());
        assert_eq!(s.municipalities[0].name, "MAHWAH");
        assert_eq!(s.municipalities[0].county, "BERGEN");
    }
}
