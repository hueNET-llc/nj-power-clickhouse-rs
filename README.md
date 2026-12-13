# [nj-power-clickhouse-rs](https://github.com/hueNET-llc/nj-power-clickhouse-rs)
[![GitHub Workflow Status](https://img.shields.io/github/actions/workflow/status/huenet-llc/nj-power-clickhouse-rs/master.yml?branch=master)](https://github.com/hueNET-llc/nj-power-clickhouse-rs/actions/workflows/master.yml)
[![Docker Image Version (latest by date)](https://img.shields.io/docker/v/rafaelwastaken/nj-power-clickhouse-rs)](https://hub.docker.com/r/rafaelwastaken/nj-power-clickhouse-rs)

A New Jersey power outages and PJM grid stats to ClickHouse exporter

## Requirements
Rust requirements are listed in `Cargo.toml`. Tables are listed in [`tables.sql`](tables.sql) and must be created before starting the exporter.

## Utilities
Outages are scraped from each utility's public outage map. Only New Jersey customers are exported for utilities that also operate in other states.

| Code   | Utility                                    | Notes |
|--------|--------------------------------------------|-------|
| `PSEG` | Public Service Electric & Gas              | |
| `JCPL` | Jersey Central Power & Light (FirstEnergy) | Only the New Jersey part of FirstEnergy's report is used |
| `ACE`  | Atlantic City Electric                     | |
| `RECO` | Rockland Electric Co. (Orange & Rockland)  | New York customers are excluded |
| `SREC` | Sussex Rural Electric Cooperative          | New York towns are excluded (`SREC_EXCLUDE_MUNICIPALITIES`). Doesn't publish outage counts or restoration times |

Municipal utilities (Vineland, Madison, Butler, etc.) don't publish outage data and are not included. Their load is still included in the PJM data.

## PJM Grid Stats
New Jersey grid stats are fetched from the [PJM Data Miner 2](https://dataminer2.pjm.com) API. New Jersey is made up of 4 PJM zones, which use the same codes as the utilities (`ACE`, `JCPL`, `PSEG`, `RECO`).

| Table                        | Interval | Description |
|------------------------------|----------|-------------|
| `nj_power_pjm_load`          | 5 min    | Load (demand) per zone. Sum the zones for the New Jersey total |
| `nj_power_pjm_interchange`   | 1 hour   | New Jersey net interchange (negative = importing from other states, positive = exporting), load and estimated in-state generation |
| `nj_power_pjm_lmp`           | 5 min    | Real-time electricity price (LMP) per zone in $/MWh |
| `nj_power_pjm_tie_flows`     | 5 min    | Actual and scheduled flow on the New Jersey to New York transmission lines (`HTP`, `LINDEN`, `SAYR`). Negative = flowing into New York |
| `nj_power_pjm_load_forecast` | 1 hour   | PJM's 7-day load forecast per zone, one set of rows per forecast revision |

#### Notes
- PJM doesn't publish generation per state, so in-state generation is estimated as `load + net interchange`
- No PJM account is needed, the public Data Miner 2 key is used by default. Set `PJM_API_KEY` to use your own key from the [PJM API portal](https://apiportal.pjm.com/)
- PJM limits non-member keys to 6 requests per minute, requests are spaced out by `PJM_MIN_REQUEST_INTERVAL`
- Missing PJM data is backfilled on startup (up to `PJM_BACKFILL_HOURS`)

## Environment Variables
Application and database configuration

| Name                  | Type | Required | Default | Description                                              |
|-----------------------|------|----------|---------|----------------------------------------------------------|
| `LOG_LEVEL`           | `str`  | No     | INFO | Logging level (DEBUG, INFO, WARNING, ERROR)                 |
| `REQUEST_TIMEOUT`     | `int`  | No     | 30   | HTTP request timeout (in seconds)                           |
| `UTILITIES`           | `str`  | No     | PSEG,JCPL,ACE,RECO,SREC | Comma-separated list of utilities to scrape  |
| `OUTAGE_SCRAPE_INTERVAL` | `int` | No   | 300  | Interval (in seconds) between scraping outages, >= 60 seconds |
| `SREC_EXCLUDE_MUNICIPALITIES` | `str` | No | Greenville,Minisink,Warwick | Comma-separated list of Sussex REC municipalities to exclude (outside of NJ) |
| `PJM_ENABLED`         | `bool` | No     | true | Enable fetching PJM grid stats                              |
| `PJM_API_KEY`         | `str`  | No     |      | PJM API key (uses the public Data Miner 2 key if not set)   |
| `PJM_SCRAPE_INTERVAL` | `int`  | No     | 300  | Interval (in seconds) between fetching PJM stats, >= 60 seconds |
| `PJM_FORECAST_INTERVAL` | `int` | No    | 3600 | Interval (in seconds) between fetching the PJM load forecast, 0 to disable |
| `PJM_BACKFILL_HOURS`  | `int`  | No     | 24   | Max hours of PJM stats to backfill on startup               |
| `PJM_MIN_REQUEST_INTERVAL` | `int` | No | 10   | Minimum time (in seconds) between PJM API requests          |
| `PJM_TIE_FLOWS`       | `str`  | No     | HTP,LINDEN,SAYR | Comma-separated list of PJM tie lines to export  |
| `CLICKHOUSE_URL`      | `str`  | Yes    |      | ClickHouse URL                                              |
| `CLICKHOUSE_USERNAME` | `str`  | No     | default | ClickHouse login username                                |
| `CLICKHOUSE_PASSWORD` | `str`  | No     |      | ClickHouse login password                                   |
| `CLICKHOUSE_DATABASE` | `str`  | No     | default | ClickHouse database name                                 |
| `CLICKHOUSE_TABLE_PREFIX` | `str` | No  | nj_power_ | ClickHouse table name prefix                           |
| `CLICKHOUSE_QUEUE_LIMIT` | `int` | No   | 100  | Max number of data waiting to be inserted to ClickHouse     |

#### Notes
- `CLICKHOUSE_USER`, `CLICKHOUSE_PASS` and `CLICKHOUSE_DB` are also accepted
- `--dry-run` prints data instead of inserting it to ClickHouse (`CLICKHOUSE_URL` is not required)
- `--once` scrapes everything once and exits

## Example Configuration

`Environment Variables`
```bash
LOG_LEVEL=INFO
UTILITIES=PSEG,JCPL,ACE,RECO,SREC
OUTAGE_SCRAPE_INTERVAL=300
PJM_SCRAPE_INTERVAL=300
CLICKHOUSE_URL=http://10.0.0.1:8123
CLICKHOUSE_USERNAME=exporter
CLICKHOUSE_PASSWORD=hunter2
CLICKHOUSE_DATABASE=metrics
CLICKHOUSE_QUEUE_LIMIT=100
```

`Docker`
```bash
docker run -d \
    --restart "unless-stopped" \
    --name "nj-power" \
    -e TZ="America/New_York" \
    -e CLICKHOUSE_URL="http://10.0.0.1:8123" \
    -e CLICKHOUSE_USERNAME="exporter" \
    -e CLICKHOUSE_PASSWORD="hunter2" \
    -e CLICKHOUSE_DATABASE="metrics" \
    rafaelwastaken/nj-power-clickhouse-rs:latest
```

## Example Queries

Customers without power per utility
```sql
SELECT time, utility, total_affected_count
FROM nj_power_outages
WHERE $__timeFilter(time)
ORDER BY time
```

Customers without power in a town
```sql
SELECT time, utility, m.affected_count, m.served_count, m.etr_time
FROM nj_power_outages
ARRAY JOIN municipality AS m
WHERE m.name = 'TRENTON CITY' AND m.county_name = 'MERCER' AND $__timeFilter(time)
ORDER BY time
```

Customers without power per county (latest)
```sql
SELECT c.name AS county, sum(c.affected_count) AS affected, sum(c.served_count) AS served
FROM nj_power_outages
ARRAY JOIN county AS c
WHERE (utility, time) IN (SELECT utility, max(time) FROM nj_power_outages GROUP BY utility)
GROUP BY county
ORDER BY affected DESC
```

New Jersey load
```sql
SELECT time, sum(load_mw) AS load_mw
FROM nj_power_pjm_load FINAL
WHERE $__timeFilter(time)
GROUP BY time
ORDER BY time
```

New Jersey load, generation and imports
```sql
SELECT time, load_mw, generation_mw, -net_interchange_mw AS imports_mw
FROM nj_power_pjm_interchange FINAL
WHERE state = 'NJ' AND $__timeFilter(time)
ORDER BY time
```

## Troubleshooting
- If a utility starts failing with HTTP 403/404 errors, its outage map IDs have probably changed. The IDs are in [`src/outages/kubra.rs`](src/outages/kubra.rs) and can be found in your browser's network tab while the outage map loads
- Sussex REC towns missing from [`src/outages/nisc.rs`](src/outages/nisc.rs) are exported with the county `UNKNOWN`
