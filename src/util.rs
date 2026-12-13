use std::time::Duration;

use anyhow::{bail, Context, Result};
use chrono::{DateTime, NaiveDateTime, TimeZone, Utc};
use chrono_tz::America::New_York;
use reqwest::Client;
use serde_json::Value;
use tokio::sync::watch;

/// Browser-like User-Agent: the outage map CDNs sometimes reject unknown clients
pub const USER_AGENT: &str = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 \
     (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36";

/// GET a URL and decode it as JSON, failing on non-2xx responses
pub async fn get_json(http: &Client, url: &str) -> Result<Value> {
    let resp = http
        .get(url)
        .send()
        .await
        .with_context(|| format!("GET {url}"))?;
    let status = resp.status();
    if !status.is_success() {
        bail!("GET {url}: HTTP {status}");
    }
    resp.json()
        .await
        .with_context(|| format!("GET {url}: invalid JSON"))
}

/// Sleep for `dur`, returning `false` early if shutdown was requested
pub async fn sleep_or_shutdown(dur: Duration, shutdown: &mut watch::Receiver<bool>) -> bool {
    if *shutdown.borrow() {
        return false;
    }
    tokio::select! {
        _ = tokio::time::sleep(dur) => true,
        _ = shutdown.changed() => false,
    }
}

/// Read a number that may be encoded as a JSON number, a numeric string,
/// or a masked string such as "<5"
pub fn num(v: &Value) -> Option<f64> {
    match v {
        Value::Number(n) => n.as_f64(),
        Value::String(s) => {
            let digits: String = s
                .chars()
                .filter(|c| c.is_ascii_digit() || *c == '.')
                .collect();
            digits.parse().ok()
        }
        _ => None,
    }
}

/// Count fields like Kubra's `cust_a` are either a number or `{"val": n, ...}`
pub fn count(v: &Value) -> Option<u32> {
    let n = match v {
        Value::Object(o) => o.get("val").and_then(num),
        other => num(other),
    }?;
    Some(n.max(0.0).round() as u32)
}

pub fn opt_str(v: &Value) -> Option<String> {
    v.as_str()
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_string)
}

pub fn percent(affected: u32, served: u32) -> f32 {
    if served == 0 {
        0.0
    } else {
        (affected as f64 / served as f64 * 100.0) as f32
    }
}

/// Parse the various estimated-time-of-restoration formats the outage maps use.
/// Strings without an offset are interpreted as US/Eastern. Returns unix seconds.
/// Non-timestamp values (e.g. "Assessing", severe weather notes) return None.
pub fn parse_etr(s: &str) -> Option<i64> {
    let s = s.trim();
    if s.is_empty() {
        return None;
    }
    let ts = if let Ok(dt) = DateTime::parse_from_rfc3339(s) {
        dt.timestamp()
    } else if let Some(dt) = ["%Y-%m-%dT%H:%M:%S%z", "%Y-%m-%dT%H:%M:%S%.f%z", "%Y-%m-%d %H:%M:%S%z"]
        .iter()
        .find_map(|f| DateTime::parse_from_str(s, f).ok())
    {
        dt.timestamp()
    } else {
        let naive = [
            "%Y-%m-%dT%H:%M:%S",
            "%Y-%m-%d %H:%M:%S",
            "%Y-%m-%d %H:%M",
            "%m/%d/%Y %I:%M %p",
            "%m/%d/%Y %I:%M:%S %p",
            "%m/%d/%Y %H:%M",
            "%m/%d/%Y %H:%M:%S",
        ]
        .iter()
        .find_map(|f| NaiveDateTime::parse_from_str(s, f).ok())?;
        New_York.from_local_datetime(&naive).earliest()?.timestamp()
    };
    // Guard against placeholder dates (0001-01-01, 1970, 9999...) that would not fit DateTime
    (946_684_800..4_102_444_800).contains(&ts).then_some(ts)
}

/// PJM timestamps are naive ("2026-12-12T01:30:00"); the *_utc fields are UTC
pub fn parse_pjm_utc(v: &Value) -> Option<i64> {
    let s = v.as_str()?;
    NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S%.f")
        .or_else(|_| NaiveDateTime::parse_from_str(s, "%Y-%m-%dT%H:%M:%S"))
        .ok()
        .map(|n| n.and_utc().timestamp())
}

pub fn now_ts() -> i64 {
    Utc::now().timestamp()
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn etr_formats() {
        assert_eq!(parse_etr("2026-12-12T05:00:00Z"), Some(1_797_051_600));
        assert_eq!(parse_etr("2026-12-12T00:00:00-0500"), Some(1_797_051_600));
        assert_eq!(parse_etr("12/12/2026 12:00 AM"), Some(1_797_051_600));
        assert_eq!(parse_etr("Assessing"), None);
        assert_eq!(parse_etr(""), None);
        assert_eq!(parse_etr("0001-01-01T00:00:00Z"), None);
    }

    #[test]
    fn counts() {
        assert_eq!(count(&json!({"val": 4, "mask": 5})), Some(4));
        assert_eq!(count(&json!(12)), Some(12));
        assert_eq!(count(&json!("<5")), Some(5));
        assert_eq!(count(&json!(null)), None);
    }

    #[test]
    fn pjm_time() {
        assert_eq!(
            parse_pjm_utc(&json!("2026-12-12T05:00:00")),
            Some(1_797_051_600)
        );
    }
}
