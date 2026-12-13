-- nj-power-clickhouse-rs tables
-- Table names below assume the default CLICKHOUSE_TABLE_PREFIX ("nj_power_").
-- All DateTime values are inserted as unix timestamps (UTC).

-- One row per utility per scrape. County / municipality stats are Nested columns
-- (query them with ARRAY JOIN, see README).
CREATE TABLE IF NOT EXISTS nj_power_outages (
    utility LowCardinality(String),               -- PSEG, JCPL, ACE, RECO, SREC
    total_outage_count Nullable(UInt32),          -- Number of outage events (NULL if the utility doesn't publish it)
    total_affected_count UInt32,                  -- Customers without power
    total_served_count UInt32,                    -- Customers served in NJ
    total_affected_percent Float32,               -- Percent of customers without power
    county Nested(
        name LowCardinality(String),
        outage_count Nullable(UInt32),
        affected_count UInt32,
        served_count UInt32,
        affected_percent Float32,
        etr_time Nullable(DateTime),              -- Estimated time of restoration
        etr_confidence LowCardinality(Nullable(String))
    ),
    municipality Nested(
        name LowCardinality(String),
        county_name LowCardinality(String),
        outage_count Nullable(UInt32),
        affected_count UInt32,
        served_count UInt32,
        affected_percent Float32,
        etr_time Nullable(DateTime),
        etr_confidence LowCardinality(Nullable(String))
    ),
    time DateTime                                 -- Scrape time
) ENGINE = MergeTree() PARTITION BY toYYYYMM(time) ORDER BY (utility, time);

-- PJM instantaneous load per NJ transmission zone (5 minute)
CREATE TABLE IF NOT EXISTS nj_power_pjm_load (
    zone LowCardinality(String),                  -- ACE, JCPL, PSEG, RECO
    load_mw Float32,
    time DateTime
) ENGINE = ReplacingMergeTree() PARTITION BY toYYYYMM(time) ORDER BY (zone, time);

-- PJM real-time (unverified) 5 minute zonal LMPs, $/MWh
CREATE TABLE IF NOT EXISTS nj_power_pjm_lmp (
    zone LowCardinality(String),                  -- ACE, JCPL, PSEG, RECO
    total_lmp Nullable(Float32),
    congestion_price Nullable(Float32),
    marginal_loss_price Nullable(Float32),
    time DateTime
) ENGINE = ReplacingMergeTree() PARTITION BY toYYYYMM(time) ORDER BY (zone, time);

-- PJM 5 minute flows on NJ-sited merchant ties into NYISO.
-- Positive = into PJM, negative = out of PJM (to New York).
CREATE TABLE IF NOT EXISTS nj_power_pjm_tie_flows (
    tie LowCardinality(String),                   -- HTP, LINDEN, SAYR
    actual_mw Nullable(Float32),
    scheduled_mw Nullable(Float32),
    time DateTime
) ENGINE = ReplacingMergeTree() PARTITION BY toYYYYMM(time) ORDER BY (tie, time);

-- PJM hourly net interchange for New Jersey (generation minus load).
-- Positive = NJ exports, negative = NJ imports from other states.
-- load_mw is the hour's average NJ zonal load; generation_mw = load_mw + net_interchange_mw.
CREATE TABLE IF NOT EXISTS nj_power_pjm_interchange (
    state LowCardinality(String),                 -- NJ
    net_interchange_mw Float32,
    load_mw Nullable(Float32),
    generation_mw Nullable(Float32),
    time DateTime                                 -- Hour beginning
) ENGINE = ReplacingMergeTree() PARTITION BY toYYYYMM(time) ORDER BY (state, time);

-- PJM 7-day hourly load forecast per NJ zone, one set of rows per forecast revision
CREATE TABLE IF NOT EXISTS nj_power_pjm_load_forecast (
    zone LowCardinality(String),                  -- ACE, JCPL, PSEG, RECO
    forecast_time DateTime,                       -- Hour beginning being forecast
    load_mw Nullable(Float32),
    evaluated_at DateTime                         -- When PJM produced the forecast
) ENGINE = ReplacingMergeTree() PARTITION BY toYYYYMM(evaluated_at) ORDER BY (zone, evaluated_at, forecast_time);
