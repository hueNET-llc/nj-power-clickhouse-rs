# nj-power-clickhouse-rs

A New Jersey power stats to ClickHouse exporter.

- **Utility outages.** It scrapes the public outage maps of every New Jersey electric utility that publishes machine-readable data, then stores statewide, county and municipality outage stats.
- **Grid statistics.** It collects [PJM](https://www.pjm.com) (regional grid operator) data for New Jersey: how much power the state is using, generating and importing, plus prices, NJ→NY tie flows and the load forecast.

It replaces the Python exporters [jcpl-nj-clickhouse](../jcpl-nj-clickhouse) and [pseg-nj-clickhouse](../pseg-nj-clickhouse). [`scripts/migrate.sh`](scripts/migrate.sh) moves their existing data into the new table.

## Data sources

### Utility outages

New Jersey has four investor-owned electric distribution companies. Each covers one PJM transmission zone. The exporter also covers the state's largest electric cooperative.

| Code   | Utility                                   | NJ customers | Outage map / format                                   | Notes |
|--------|-------------------------------------------|--------------|-------------------------------------------------------|-------|
| `PSEG` | Public Service Electric & Gas             | ~2.3M        | Kubra Storm Center 5 (`kubra.io`)                     | NJ only |
| `JCPL` | Jersey Central Power & Light (FirstEnergy)| ~1.16M       | Kubra Storm Center 5                                  | Only the `NEW JERSEY` state node of the report is used |
| `ACE`  | Atlantic City Electric (Exelon)           | ~560k        | Kubra Storm Center 5, via ACE's NJ BPU report app     | NJ only |
| `RECO` | Rockland Electric Co. (Orange & Rockland) | ~75k         | Kubra/iFactor Storm Center 4 (`outagemap.oru.com`)    | Uses O&R's NJ-only `report_nj.json`. New York customers are excluded |
| `SREC` | Sussex Rural Electric Cooperative         | ~12.5k       | NISC Web Outage Viewer (`outages.sussexrec.com`)      | NY towns (Greenville, Minisink, Warwick) are dropped. No outage counts or ETRs. Counties come from a built-in municipality → county map |

Every utility produces the same shape of data:

- Statewide (NJ) totals: outage events, customers affected, customers served and percent affected.
- Per county and per municipality: the same stats, plus the estimated time of restoration (ETR) where the utility publishes one.

**Not covered:** NJ's municipal electric utilities, such as Vineland, Madison, Butler, Lavallette, Seaside Heights, Park Ridge, Pemberton, South River and Milltown. None of them publish a machine-readable outage feed. Their load is still included in the PJM zone data below.

### PJM grid data (New Jersey)

The data comes from the [PJM Data Miner 2](https://dataminer2.pjm.com) API. New Jersey corresponds to four PJM zones. In every PJM table they use the same codes as the outages table: `ACE` (PJM `AE`/`AECO`), `JCPL` (`JC`), `PSEG` (`PS`) and `RECO`.

| Table                        | PJM feed                     | Resolution | What it is |
|------------------------------|------------------------------|------------|------------|
| `nj_power_pjm_load`          | `inst_load`                  | 5 min      | Real-time load (demand) per NJ zone. Sum the zones for the statewide load |
| `nj_power_pjm_interchange`   | `state_net_interchange`      | hourly     | NJ net interchange, i.e. in-state generation minus load. **Negative = NJ is importing** from other states, positive = exporting. Also stores the hour's average NJ load and the derived in-state generation (`load + net interchange`) |
| `nj_power_pjm_lmp`           | `rt_unverified_fivemin_lmps` | 5 min      | Real-time zonal electricity price (LMP) in $/MWh, with its congestion and loss components |
| `nj_power_pjm_tie_flows`     | `five_min_tie_flows`         | 5 min      | Actual vs. scheduled MW on the merchant transmission lines that leave NJ for New York: `HTP` (Hudson Project, Ridgefield→Manhattan), `LINDEN` (Linden VFT→Staten Island) and `SAYR` (Neptune, Sayreville→Long Island). Negative = flowing out of PJM into NY |
| `nj_power_pjm_load_forecast` | `load_frcstd_7_day`          | hourly     | PJM's 7-day hourly load forecast per NJ zone. One set of rows per forecast revision, so forecast accuracy can be compared later |

Notes:

- PJM publishes generation by fuel type and solar/wind output only for its whole 13-state footprint, not per state. So NJ generation here is derived from the net interchange: `generation_mw = load_mw + net_interchange_mw`. `load_mw` is the hourly average of the 5-minute zonal loads. If a zone is missing samples for that hour, both columns are `NULL`.
- No PJM account is needed. By default the exporter reads the public key that the Data Miner 2 website itself uses. To use a key from your own [PJM API portal](https://apiportal.pjm.com/) account, set `PJM_API_KEY`.
- PJM limits non-member keys to 6 requests per minute. The exporter spaces its PJM requests at least `PJM_MIN_REQUEST_INTERVAL` (10s) apart. A full 5-minute cycle needs 4–6 requests.
- On startup the exporter reads the newest stored timestamp of each PJM table and backfills from there, at most `PJM_BACKFILL_HOURS` (24h) back. A restart or outage therefore leaves no gaps and no duplicates.

## Tables

[`tables.sql`](tables.sql) has the full schema, created with `IF NOT EXISTS`. Table names use the `CLICKHOUSE_TABLE_PREFIX` (default `nj_power_`):

| Table | Engine | Key |
|---|---|---|
| `nj_power_outages` | MergeTree | `(utility, time)`. One row per utility per scrape. Counties and municipalities are `Nested` columns |
| `nj_power_pjm_load` | ReplacingMergeTree | `(zone, time)` |
| `nj_power_pjm_lmp` | ReplacingMergeTree | `(zone, time)` |
| `nj_power_pjm_tie_flows` | ReplacingMergeTree | `(tie, time)` |
| `nj_power_pjm_interchange` | ReplacingMergeTree | `(state, time)` |
| `nj_power_pjm_load_forecast` | ReplacingMergeTree | `(zone, evaluated_at, forecast_time)` |

You can create the tables in either of two ways:

- Run `clickhouse-client -d homelab --multiquery < tables.sql`.
- Run the migration script with `--create-tables`. It applies a custom prefix automatically.

## Environment variables

You can also pass any of these as a command-line flag; run `--help` to list them.

| Name | Type | Required | Default | Description |
|------|------|----------|---------|-------------|
| `CLICKHOUSE_URL` | `str` | **Yes**\* | | ClickHouse HTTP URL, e.g. `http://10.0.0.1:8123` |
| `CLICKHOUSE_USER` | `str` | No | `default` | ClickHouse username (`CLICKHOUSE_USERNAME` also accepted) |
| `CLICKHOUSE_PASS` | `str` | No | *(empty)* | ClickHouse password (`CLICKHOUSE_PASSWORD` also accepted) |
| `CLICKHOUSE_DB` | `str` | No | `default` | ClickHouse database (`CLICKHOUSE_DATABASE` also accepted) |
| `CLICKHOUSE_TABLE_PREFIX` | `str` | No | `nj_power_` | Prefix for all table names |
| `CLICKHOUSE_QUEUE_LIMIT` | `int` | No | `100` | Max insert batches waiting for ClickHouse before scrapers pause |
| `UTILITIES` | `list` | No | `PSEG,JCPL,ACE,RECO,SREC` | Comma-separated utilities to scrape (empty = none) |
| `OUTAGE_SCRAPE_INTERVAL` | `int` | No | `300` | Seconds between outage scrapes (minimum 60) |
| `SREC_EXCLUDE_MUNICIPALITIES` | `list` | No | `Greenville,Minisink,Warwick` | Sussex REC municipalities outside NJ to drop |
| `PJM_ENABLED` | `bool` | No | `true` | Collect PJM grid data |
| `PJM_API_KEY` | `str` | No | *(public Data Miner key)* | Your own PJM API subscription key |
| `PJM_SCRAPE_INTERVAL` | `int` | No | `300` | Seconds between PJM polls (minimum 60) |
| `PJM_FORECAST_INTERVAL` | `int` | No | `3600` | Seconds between load forecast polls (`0` disables it) |
| `PJM_BACKFILL_HOURS` | `int` | No | `24` | Max hours of PJM data to backfill on startup |
| `PJM_MIN_REQUEST_INTERVAL` | `int` | No | `10` | Min seconds between PJM API requests |
| `PJM_TIE_FLOWS` | `list` | No | `HTP,LINDEN,SAYR` | PJM tie lines to record |
| `REQUEST_TIMEOUT` | `int` | No | `30` | HTTP timeout in seconds |
| `LOG_LEVEL` | `str` | No | `INFO` | `DEBUG`, `INFO`, `WARNING`, `ERROR` (or `10`–`40`). `RUST_LOG` overrides it |

\* Not required with `--dry-run`.

Command-line only flags:

- `--dry-run` prints rows as JSON to stdout instead of inserting them, so no ClickHouse is needed.
- `--once` runs each enabled scraper one time, flushes the inserts and exits.

## Running

### Docker

```bash
docker run -d \
    --restart "unless-stopped" \
    --name "nj-power" \
    -e TZ="America/New_York" \
    -e CLICKHOUSE_URL="http://10.0.0.1:8123" \
    -e CLICKHOUSE_USER="exporter" \
    -e CLICKHOUSE_PASS="hunter2" \
    -e CLICKHOUSE_DB="homelab" \
    rafaelwastaken/nj-power-clickhouse-rs:latest
```

To try it without ClickHouse:

```bash
docker run --rm rafaelwastaken/nj-power-clickhouse-rs --dry-run --once
```

### From source

```bash
cargo build --release
cp .env.example .env   # edit, then export the variables
./target/release/nj-power-clickhouse-rs
```

## Migrating from the Python exporters

[`scripts/migrate.sh`](scripts/migrate.sh) copies the existing data into `nj_power_outages`:

- **`pseg_nj_outages`** already stores one row per scrape. Its `Array(Nested(...))` columns are flattened. Per-area outage counts were never stored, so they become `NULL`.
- **`jcpl_nj_outages`** stores one row per town per scrape. The Python exporter stamped each row with its own `now()`, so the rows of one scrape can differ by a second or two. The script regroups rows into scrapes wherever there is a gap of more than 60 seconds between them (change this with `--jcpl-gap`). County ETRs were never stored, so they become `NULL`.

Everything runs inside ClickHouse as `INSERT … SELECT`, one month at a time. The old tables are only read; the script never modifies or drops them.

The script is safe to re-run: it skips any scrape time that is already in the target table. That also means you can start the new exporter first and migrate afterwards.

The script needs `sh` and `curl`, and both are in the exporter image. It reads the same environment variables as the exporter. These extra variables point it at the old tables:

| Name | Default | Description |
|------|---------|-------------|
| `SOURCE_DB` | `$CLICKHOUSE_DB` | Database holding the old tables |
| `JCPL_TABLE` | `jcpl_nj_outages` | Old JCP&L table. Use the MergeTree table, not `jcpl_nj_outages_buffer` |
| `PSEG_TABLE` | `pseg_nj_outages` | Old PSE&G table |

Options: `--dry-run`, `--create-tables`, `--skip-jcpl`, `--skip-pseg`, `--jcpl-gap N`.

```bash
ENV="-e CLICKHOUSE_URL=http://10.0.0.1:8123 -e CLICKHOUSE_USER=exporter -e CLICKHOUSE_PASS=hunter2 -e CLICKHOUSE_DB=homelab"
MIGRATE="/usr/share/nj-power-clickhouse-rs/scripts/migrate.sh"

# 1. See what would be migrated
docker run --rm $ENV --entrypoint sh rafaelwastaken/nj-power-clickhouse-rs $MIGRATE --dry-run

# 2. Create the new tables and migrate
docker run --rm $ENV --entrypoint sh rafaelwastaken/nj-power-clickhouse-rs $MIGRATE --create-tables

# 3. Start the new exporter, stop the old jcpl-nj / pseg-nj containers,
#    then run the script once more to pick up anything they wrote in between
docker run --rm $ENV --entrypoint sh rafaelwastaken/nj-power-clickhouse-rs $MIGRATE
```

Once you have checked the data, you can drop the old tables (and `jcpl_nj_outages_buffer`) by hand.

## Example queries

Statewide customers without power, per utility:

```sql
SELECT time, utility, total_affected_count
FROM nj_power_outages
WHERE $__timeFilter(time)
ORDER BY time
```

One town over time. Town names can repeat across counties, so also filter on the county:

```sql
SELECT time, utility, m.affected_count, m.served_count, m.etr_time
FROM nj_power_outages
ARRAY JOIN municipality AS m
WHERE m.name = 'ROXBURY TWP' AND m.county_name = 'MORRIS' AND $__timeFilter(time)
ORDER BY time
```

Customers out per county across all utilities, from the latest scrape of each utility:

```sql
SELECT c.name AS county, sum(c.affected_count) AS out, sum(c.served_count) AS served
FROM nj_power_outages
ARRAY JOIN county AS c
WHERE (utility, time) IN (SELECT utility, max(time) FROM nj_power_outages GROUP BY utility)
GROUP BY county
ORDER BY out DESC
```

NJ statewide load (5-minute):

```sql
SELECT time, sum(load_mw) AS nj_load_mw
FROM nj_power_pjm_load FINAL
WHERE $__timeFilter(time)
GROUP BY time
ORDER BY time
```

NJ load vs. in-state generation vs. imports (hourly):

```sql
SELECT time, load_mw, generation_mw, -net_interchange_mw AS imports_mw
FROM nj_power_pjm_interchange FINAL
WHERE state = 'NJ' AND $__timeFilter(time)
ORDER BY time
```

Latest load forecast per zone:

```sql
SELECT forecast_time, zone, load_mw
FROM nj_power_pjm_load_forecast
WHERE (zone, evaluated_at) IN (SELECT zone, max(evaluated_at) FROM nj_power_pjm_load_forecast GROUP BY zone)
ORDER BY forecast_time, zone
```

## Maintenance notes

- **Changed outage map IDs.** The Kubra stormcenter, view and report IDs are fixed in [`src/outages/kubra.rs`](src/outages/kubra.rs). If a utility redesigns its map and the scrape starts failing with HTTP 403/404, find the new IDs in the browser's network tab while the map loads. They appear in the `currentState` and `*_report.json` requests.
- **Unknown Sussex REC towns.** If Sussex REC adds a town missing from the built-in map in [`src/outages/nisc.rs`](src/outages/nisc.rs), it is stored under county `UNKNOWN` until the map is updated.
