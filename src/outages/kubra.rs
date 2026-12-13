//! Kubra Storm Center 5 outage maps (PSE&G, JCP&L, Atlantic City Electric).
//!
//! 1. `{state_base}/stormcenter/api/v1/stormcenters/{sc}/views/{view}/currentState`
//!    returns the current data directory (`data.interval_generation_data`).
//! 2. `https://kubra.io/{directory}/public/reports/{report}_report.json` holds the
//!    county -> municipality report (optionally nested under a state node).

use anyhow::{Context, Result};
use reqwest::Client;
use serde_json::Value;

use super::{Area, Snapshot, Utility};
use crate::util::{count, get_json, opt_str, parse_etr, percent};

pub struct KubraSource {
    /// Host serving the stormcenter API (some utilities proxy it)
    pub state_base: &'static str,
    pub stormcenter: &'static str,
    pub view: &'static str,
    /// County/municipality report id
    pub report: &'static str,
}

pub const PSEG: KubraSource = KubraSource {
    state_base: "https://kubra.io",
    stormcenter: "79d82478-c10a-4956-a045-89de3cda618c",
    view: "bdb7f5be-1c1a-46fa-862e-ebdf21851d2e",
    report: "e2d9e8d8-113c-423b-af59-0de1bc440376",
};

pub const JCPL: KubraSource = KubraSource {
    state_base: "https://kubra.io",
    stormcenter: "6c715f0e-bbec-465f-98cc-0b81623744be",
    view: "fcd7c23d-de37-4471-8ca3-37c3260f94fa",
    report: "10ecc9a7-094a-46e3-a733-cbebe39cf407",
};

/// ACE's NJ BPU report app (outagemap.atlanticcityelectric.com) proxies the
/// stormcenter API; the data files themselves are served from kubra.io.
pub const ACE: KubraSource = KubraSource {
    state_base: "https://phi-ace.outagemaps.com/bpu/sc5",
    stormcenter: "4b4c1b8f-d2fe-4d2a-877d-a704f764db98",
    view: "7f053cec-c706-4e9b-90d7-cc001b17e38b",
    report: "378fe3e0-908c-444b-9221-3aa8c1cd28c2",
};

const DATA_BASE: &str = "https://kubra.io";
const STATE_NAME: &str = "NEW JERSEY";

pub async fn scrape(http: &Client, utility: Utility, src: &KubraSource) -> Result<Snapshot> {
    let state_url = format!(
        "{}/stormcenter/api/v1/stormcenters/{}/views/{}/currentState",
        src.state_base, src.stormcenter, src.view
    );
    let state = get_json(http, &state_url).await?;
    let data_path = state["data"]["interval_generation_data"]
        .as_str()
        .context("currentState has no data.interval_generation_data")?;
    let report_url = format!(
        "{}/{}/public/reports/{}_report.json",
        DATA_BASE,
        data_path.trim_matches('/'),
        src.report
    );
    let report = get_json(http, &report_url).await?;
    parse(utility, &report)
}

fn area(node: &Value, county: &str) -> Area {
    let affected = count(&node["cust_a"]).unwrap_or(0);
    let served = count(&node["cust_s"]).unwrap_or(0);
    Area {
        name: opt_str(&node["name"]).unwrap_or_default().to_uppercase(),
        county: county.to_string(),
        outage_count: count(&node["n_out"]),
        affected,
        served,
        affected_percent: percent(affected, served),
        etr: node["etr"].as_str().and_then(parse_etr),
        etr_confidence: opt_str(&node["etr_confidence"]),
    }
}

pub fn parse(utility: Utility, report: &Value) -> Result<Snapshot> {
    let fd = &report["file_data"];
    let top = fd["areas"]
        .as_array()
        .context("report has no file_data.areas")?;

    // Multi-state reports (e.g. FirstEnergy) nest counties under state nodes:
    // keep only New Jersey. Single-state reports list counties at the top level.
    let state_nodes: Vec<&Value> = top.iter().filter(|a| a["key"] == "state").collect();
    let (totals, county_nodes): (&Value, Vec<&Value>) = if state_nodes.is_empty() {
        (&fd["totals"], top.iter().collect())
    } else {
        let nj = state_nodes
            .into_iter()
            .find(|a| {
                a["name"]
                    .as_str()
                    .is_some_and(|n| n.eq_ignore_ascii_case(STATE_NAME))
            })
            .context("report has no NEW JERSEY state node")?;
        let counties = nj["areas"].as_array().map(|a| a.iter().collect()).unwrap_or_default();
        (nj, counties)
    };

    let mut counties = Vec::with_capacity(county_nodes.len());
    let mut municipalities = Vec::new();
    for c in county_nodes {
        let county = area(c, "");
        if let Some(munis) = c["areas"].as_array() {
            municipalities.extend(munis.iter().map(|m| area(m, &county.name)));
        }
        counties.push(county);
    }

    // Totals node missing -> sum the counties
    let total_affected = count(&totals["cust_a"])
        .unwrap_or_else(|| counties.iter().map(|c| c.affected).sum());
    let total_served = count(&totals["cust_s"])
        .unwrap_or_else(|| counties.iter().map(|c| c.served).sum());
    let total_outage_count =
        count(&totals["n_out"]).or_else(|| counties.iter().map(|c| c.outage_count).sum());

    Ok(Snapshot {
        utility: utility.code(),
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
    fn state_nested_report() {
        let r = json!({"file_data": {"totals": {"cust_a": {"val": 999}}, "areas": [
            {"key": "state", "name": "NEW JERSEY", "cust_a": {"val": 18}, "cust_s": 1000, "n_out": 7,
             "areas": [{"key": "county", "name": "MERCER", "cust_a": {"val": 18}, "cust_s": 500, "n_out": 7,
                        "etr": "2026-12-12T05:00:00Z", "etr_confidence": null,
                        "areas": [{"key": "Township", "name": "Hopewell Township", "cust_a": {"val": 18},
                                   "cust_s": 100, "n_out": 7, "etr": ""}]}]},
            {"key": "state", "name": "OHIO", "cust_a": {"val": 5}, "cust_s": 5, "areas": []}
        ]}});
        let s = parse(Utility::Jcpl, &r).unwrap();
        assert_eq!((s.total_affected, s.total_served, s.total_outage_count), (18, 1000, Some(7)));
        assert_eq!(s.counties.len(), 1);
        assert_eq!(s.counties[0].etr, Some(1_797_051_600));
        assert_eq!(s.municipalities[0].name, "HOPEWELL TOWNSHIP");
        assert_eq!(s.municipalities[0].county, "MERCER");
        assert_eq!(s.municipalities[0].etr, None);
    }

    #[test]
    fn flat_report() {
        let r = json!({"file_data": {"totals": {"cust_a": {"val": 13}, "cust_s": 2000, "n_out": 3}, "areas": [
            {"key": "county", "name": "SOMERSET", "cust_a": {"val": 13}, "cust_s": 2000, "n_out": 3,
             "areas": [{"key": "muni", "name": "GREEN BROOK TWP", "cust_a": {"val": 4, "mask": 5}, "cust_s": 400}]}
        ]}});
        let s = parse(Utility::Pseg, &r).unwrap();
        assert_eq!((s.total_affected, s.total_served, s.total_outage_count), (13, 2000, Some(3)));
        assert_eq!(s.municipalities[0].affected, 4);
        assert!((s.municipalities[0].affected_percent - 1.0).abs() < 1e-6);
    }
}
