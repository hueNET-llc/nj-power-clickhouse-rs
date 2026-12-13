use clap::{ArgAction, Parser};

/// New Jersey electric utility outage + PJM grid statistics exporter for ClickHouse.
///
/// Every option can be set with the environment variable shown next to it.
#[derive(Parser, Debug, Clone)]
#[command(version, about)]
pub struct Config {
    /// ClickHouse HTTP URL (e.g. http://10.0.0.1:8123). Not required with --dry-run.
    #[arg(long, env = "CLICKHOUSE_URL")]
    pub clickhouse_url: Option<String>,

    /// ClickHouse username (CLICKHOUSE_USERNAME is also accepted)
    #[arg(long, env = "CLICKHOUSE_USER", default_value = "default")]
    pub clickhouse_user: String,

    /// ClickHouse password (CLICKHOUSE_PASSWORD is also accepted)
    #[arg(long, env = "CLICKHOUSE_PASS", default_value = "", hide_env_values = true)]
    pub clickhouse_pass: String,

    /// ClickHouse database (CLICKHOUSE_DATABASE is also accepted)
    #[arg(long, env = "CLICKHOUSE_DB", default_value = "default")]
    pub clickhouse_db: String,

    /// Prefix for every table name (outages, pjm_load, pjm_lmp, ...)
    #[arg(long, env = "CLICKHOUSE_TABLE_PREFIX", default_value = "nj_power_")]
    pub table_prefix: String,

    /// Max number of insert batches waiting for ClickHouse before scrapers block
    #[arg(long, env = "CLICKHOUSE_QUEUE_LIMIT", default_value_t = 100)]
    pub queue_limit: usize,

    /// Comma-separated utilities to scrape: PSEG, JCPL, ACE, RECO, SREC (empty = none)
    #[arg(
        long,
        env = "UTILITIES",
        value_delimiter = ',',
        default_value = "PSEG,JCPL,ACE,RECO,SREC"
    )]
    pub utilities: Vec<String>,

    /// Seconds between utility outage scrapes (minimum 60)
    #[arg(long, env = "OUTAGE_SCRAPE_INTERVAL", default_value_t = 300)]
    pub outage_interval: u64,

    /// Sussex REC municipalities to drop because they are outside New Jersey
    #[arg(
        long,
        env = "SREC_EXCLUDE_MUNICIPALITIES",
        value_delimiter = ',',
        default_value = "Greenville,Minisink,Warwick"
    )]
    pub srec_exclude: Vec<String>,

    /// Scrape PJM grid statistics for New Jersey
    #[arg(long, env = "PJM_ENABLED", default_value_t = true, action = ArgAction::Set)]
    pub pjm_enabled: bool,

    /// PJM Data Miner API subscription key. Defaults to the public Data Miner 2 web key.
    #[arg(long, env = "PJM_API_KEY", hide_env_values = true)]
    pub pjm_api_key: Option<String>,

    /// Seconds between PJM 5-minute feed polls (load, LMP, tie flows, net interchange; minimum 60)
    #[arg(long, env = "PJM_SCRAPE_INTERVAL", default_value_t = 300)]
    pub pjm_interval: u64,

    /// Seconds between PJM 7-day load forecast polls (0 disables the forecast)
    #[arg(long, env = "PJM_FORECAST_INTERVAL", default_value_t = 3600)]
    pub pjm_forecast_interval: u64,

    /// How far back (hours) PJM data is backfilled on startup / after downtime
    #[arg(long, env = "PJM_BACKFILL_HOURS", default_value_t = 24)]
    pub pjm_backfill_hours: i64,

    /// Minimum seconds between PJM API requests (non-member keys allow 6/minute)
    #[arg(long, env = "PJM_MIN_REQUEST_INTERVAL", default_value_t = 10)]
    pub pjm_min_request_interval: u64,

    /// Comma-separated PJM tie lines to record (NJ-sited merchant ties into NYISO)
    #[arg(
        long,
        env = "PJM_TIE_FLOWS",
        value_delimiter = ',',
        default_value = "HTP,LINDEN,SAYR"
    )]
    pub pjm_tie_flows: Vec<String>,

    /// HTTP request timeout in seconds
    #[arg(long, env = "REQUEST_TIMEOUT", default_value_t = 30)]
    pub request_timeout: u64,

    /// Log level: DEBUG, INFO, WARNING, ERROR (or 10/20/30/40). RUST_LOG overrides it.
    #[arg(long, env = "LOG_LEVEL", default_value = "INFO")]
    pub log_level: String,

    /// Print rows as JSON to stdout instead of inserting into ClickHouse
    #[arg(long)]
    pub dry_run: bool,

    /// Run every enabled scraper once, flush inserts and exit
    #[arg(long)]
    pub once: bool,
}

impl Config {
    pub fn load() -> Self {
        // Accept the alternate variable names used by the old Python exporters' README
        for (alias, canonical) in [
            ("CLICKHOUSE_USERNAME", "CLICKHOUSE_USER"),
            ("CLICKHOUSE_PASSWORD", "CLICKHOUSE_PASS"),
            ("CLICKHOUSE_DATABASE", "CLICKHOUSE_DB"),
        ] {
            if std::env::var_os(canonical).is_none() {
                if let Some(v) = std::env::var_os(alias) {
                    std::env::set_var(canonical, v);
                }
            }
        }
        let mut cfg = Config::parse();
        cfg.outage_interval = cfg.outage_interval.max(60);
        cfg.pjm_interval = cfg.pjm_interval.max(60);
        cfg.pjm_backfill_hours = cfg.pjm_backfill_hours.max(1);
        cfg.utilities = cfg
            .utilities
            .iter()
            .map(|u| u.trim().to_uppercase())
            .filter(|u| !u.is_empty())
            .collect();
        cfg
    }

    pub fn table(&self, name: &str) -> String {
        format!("{}{}", self.table_prefix, name)
    }

    /// Map LOG_LEVEL (Python-style names or numbers) to a tracing filter directive
    pub fn tracing_level(&self) -> &'static str {
        match self.log_level.trim().to_uppercase().as_str() {
            "TRACE" | "5" => "trace",
            "DEBUG" | "10" => "debug",
            "WARNING" | "WARN" | "30" => "warn",
            "ERROR" | "CRITICAL" | "40" | "50" => "error",
            _ => "info",
        }
    }
}
