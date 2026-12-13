//! NISC "Web Outage Viewer" maps (Sussex Rural Electric Cooperative).
//!
//! `/data/boundaries.json` lists boundary groups, each with per-municipality
//! `customersOutNow` / `customersServed`. The co-op also serves a handful of
//! New York towns, which are removed via `SREC_EXCLUDE_MUNICIPALITIES`.
//! The viewer has no county level and no per-area outage counts or ETRs.

use anyhow::{Context, Result};
use reqwest::Client;
use serde_json::Value;

use super::{counties_from_munis, Area, Snapshot, Utility};
use crate::util::{count, get_json, opt_str, percent};

const SREC_BASE: &str = "https://outages.sussexrec.com";

/// NJ county for each municipality the co-op is known to serve
fn srec_county(muni: &str) -> &'static str {
    match muni {
        "LAFAYETTE" | "HARDYSTON" | "FRANKFORD" | "VERNON" | "WANTAGE" | "MONTAGUE"
        | "SPARTA" | "HAMPTON" | "BRANCHVILLE" | "SUSSEX" | "HAMBURG" | "FRANKLIN"
        | "STILLWATER" | "SANDYSTON" | "WALPACK" | "NEWTON" | "ANDOVER" | "GREEN" => "SUSSEX",
        "PICATINNY" | "JEFFERSON" | "ROCKAWAY" => "MORRIS",
        "WEST MILFORD" => "PASSAIC",
        "HARDWICK" | "BLAIRSTOWN" | "KNOWLTON" => "WARREN",
        _ => "UNKNOWN",
    }
}

pub async fn scrape_srec(http: &Client, exclude: &[String]) -> Result<Snapshot> {
    let groups = get_json(http, &format!("{SREC_BASE}/data/boundaries.json")).await?;
    parse(&groups, exclude)
}

pub fn parse(groups: &Value, exclude: &[String]) -> Result<Snapshot> {
    let groups = groups.as_array().context("boundaries.json is not an array")?;
    let mut municipalities: Vec<Area> = Vec::new();
    for group in groups {
        for b in group["boundaries"].as_array().into_iter().flatten() {
            let Some(name) = opt_str(&b["name"]) else { continue };
            if exclude.iter().any(|x| x.trim().eq_ignore_ascii_case(&name)) {
                continue;
            }
            let name = name.to_uppercase();
            // The same municipality can appear in more than one group
            if municipalities.iter().any(|m| m.name == name) {
                continue;
            }
            let affected = count(&b["customersOutNow"]).unwrap_or(0);
            let served = count(&b["customersServed"]).unwrap_or(0);
            municipalities.push(Area {
                county: srec_county(&name).to_string(),
                name,
                outage_count: None,
                affected,
                served,
                affected_percent: percent(affected, served),
                etr: None,
                etr_confidence: None,
            });
        }
    }
    let counties = counties_from_munis(&municipalities);
    let total_affected = municipalities.iter().map(|m| m.affected).sum();
    let total_served = municipalities.iter().map(|m| m.served).sum();
    Ok(Snapshot {
        utility: Utility::Srec.code(),
        total_outage_count: None,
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
    fn filters_new_york() {
        let g = json!([{"name": "MuniPica", "boundaries": [
            {"name": "Vernon", "customersOutNow": 10, "customersServed": 7042},
            {"name": "Wantage", "customersOutNow": 0, "customersServed": 3231},
            {"name": "Picatinny", "customersOutNow": 1, "customersServed": 611},
            {"name": "Greenville", "customersOutNow": 5, "customersServed": 161}
        ]}]);
        let ex = vec!["Greenville".to_string(), "Minisink".to_string()];
        let s = parse(&g, &ex).unwrap();
        assert_eq!((s.total_affected, s.total_served), (11, 7042 + 3231 + 611));
        assert_eq!(s.municipalities.len(), 3);
        assert_eq!(s.counties.len(), 2);
        assert_eq!(s.counties[0].name, "SUSSEX");
        assert_eq!(s.counties[0].affected, 10);
        assert_eq!(s.counties[1].name, "MORRIS");
        assert_eq!(s.counties[0].outage_count, None);
    }
}
