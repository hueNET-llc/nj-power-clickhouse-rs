#!/bin/sh
# Migrate data from the old Python exporters (jcpl-nj-clickhouse, pseg-nj-clickhouse)
# into the nj-power-clickhouse-rs outages table.
#
# Everything runs inside ClickHouse (INSERT ... SELECT), one month at a time.
# It is safe to re-run: scrape times already present in the target table are skipped,
# so it can also be run after the new exporter has started writing.
# The old tables are only read, never modified or dropped.
#
# Requires: sh, curl (7.76+)
#
# Environment (same names as the exporter):
#   CLICKHOUSE_URL            e.g. http://10.0.0.1:8123            (required)
#   CLICKHOUSE_USER           default: default
#   CLICKHOUSE_PASS           default: empty
#   CLICKHOUSE_DB             database holding the new tables     default: default
#   CLICKHOUSE_TABLE_PREFIX   default: nj_power_
#   SOURCE_DB                 database holding the old tables     default: $CLICKHOUSE_DB
#   JCPL_TABLE                old JCP&L table (not the buffer)    default: jcpl_nj_outages
#   PSEG_TABLE                old PSE&G table                     default: pseg_nj_outages
#
# Options:
#   --dry-run        Only report what would be migrated
#   --create-tables  Create the new tables from tables.sql first (CREATE TABLE IF NOT EXISTS)
#   --skip-jcpl      Don't migrate JCP&L
#   --skip-pseg      Don't migrate PSE&G
#   --jcpl-gap N     Seconds between rows that start a new JCP&L scrape (default 60)
set -eu

DRY_RUN=0
CREATE_TABLES=0
DO_JCPL=1
DO_PSEG=1
JCPL_GAP=60

while [ $# -gt 0 ]; do
    case "$1" in
        --dry-run) DRY_RUN=1 ;;
        --create-tables) CREATE_TABLES=1 ;;
        --skip-jcpl) DO_JCPL=0 ;;
        --skip-pseg) DO_PSEG=0 ;;
        --jcpl-gap) shift; JCPL_GAP="$1" ;;
        -h|--help) sed -n '2,32p' "$0"; exit 0 ;;
        *) echo "Unknown option: $1" >&2; exit 2 ;;
    esac
    shift
done

: "${CLICKHOUSE_URL:?CLICKHOUSE_URL is required}"
CH_USER="${CLICKHOUSE_USER:-${CLICKHOUSE_USERNAME:-default}}"
CH_PASS="${CLICKHOUSE_PASS:-${CLICKHOUSE_PASSWORD:-}}"
CH_DB="${CLICKHOUSE_DB:-${CLICKHOUSE_DATABASE:-default}}"
PREFIX="${CLICKHOUSE_TABLE_PREFIX:-nj_power_}"
SRC_DB="${SOURCE_DB:-$CH_DB}"
JCPL_SRC="\`$SRC_DB\`.\`${JCPL_TABLE:-jcpl_nj_outages}\`"
PSEG_SRC="\`$SRC_DB\`.\`${PSEG_TABLE:-pseg_nj_outages}\`"
TARGET="\`$CH_DB\`.\`${PREFIX}outages\`"
HELPER="\`$CH_DB\`.\`${PREFIX}migrate_jcpl_scrapes\`"
SCRIPT_DIR=$(cd "$(dirname "$0")" && pwd)

case "$JCPL_GAP" in ''|*[!0-9]*) echo "--jcpl-gap must be a number" >&2; exit 2 ;; esac

RESP=$(mktemp)
trap 'rm -f "$RESP"' EXIT

# Run one SQL statement and print the response; on error print ClickHouse's message
ch() {
    code=$(curl -sS -o "$RESP" -w '%{http_code}' \
        -H "X-ClickHouse-User: $CH_USER" \
        -H "X-ClickHouse-Key: $CH_PASS" \
        --data-binary "$1" \
        "${CLICKHOUSE_URL%/}/?database=$CH_DB") || return 1
    if [ "$code" != 200 ]; then
        echo "ClickHouse HTTP $code: $(cat "$RESP")" >&2
        return 1
    fi
    cat "$RESP"
}

log() { printf '%s %s\n' "$(date '+%H:%M:%S')" "$*" >&2; }

COLUMNS='utility, total_outage_count, total_affected_count, total_served_count, total_affected_percent,
    `county.name`, `county.outage_count`, `county.affected_count`, `county.served_count`,
    `county.affected_percent`, `county.etr_time`, `county.etr_confidence`,
    `municipality.name`, `municipality.county_name`, `municipality.outage_count`,
    `municipality.affected_count`, `municipality.served_count`, `municipality.affected_percent`,
    `municipality.etr_time`, `municipality.etr_confidence`, time'

# ---------------------------------------------------------------------------
if [ "$CREATE_TABLES" = 1 ]; then
    if [ "$DRY_RUN" = 1 ]; then
        log "[dry-run] would create tables from tables.sql"
    else
        log "Creating tables from tables.sql (prefix ${PREFIX})"
        # Strip comments, apply the prefix, run each statement separately
        sed -e 's/--.*$//' -e "s/nj_power_/${PREFIX}/g" "$SCRIPT_DIR/../tables.sql" \
            | tr '\n' ' ' | tr ';' '\n' \
            | while IFS= read -r stmt; do
                case "$stmt" in *[!\ ]*) ch "$stmt" >/dev/null ;; esac
            done
    fi
fi

if [ "$(ch "EXISTS TABLE $TARGET")" != 1 ]; then
    if [ "$DRY_RUN" = 1 ]; then
        log "[dry-run] $TARGET does not exist yet, assuming it is empty"
        TARGET="(SELECT '' AS utility, toDateTime(0) AS time LIMIT 0)"
    else
        echo "Target table $TARGET does not exist (use --create-tables)" >&2
        exit 1
    fi
fi

# ---------------------------------------------------------------------------
# PSE&G: one row per scrape already. county/municipality are Array(Nested(...)),
# i.e. arrays of single-element arrays of named tuples -> arrayFlatten them.
migrate_pseg() {
    log "PSEG: reading months from $PSEG_SRC"
    months=$(ch "SELECT DISTINCT toYYYYMM(time) AS m FROM $PSEG_SRC ORDER BY m FORMAT TabSeparated")
    [ -n "$months" ] || { log "PSEG: source table is empty"; return; }
    for m in $months; do
        new="time NOT IN (SELECT time FROM $TARGET WHERE utility = 'PSEG' AND toYYYYMM(time) = $m)"
        if [ "$DRY_RUN" = 1 ]; then
            n=$(ch "SELECT count() FROM $PSEG_SRC WHERE toYYYYMM(time) = $m AND $new")
            log "PSEG $m: would insert $n scrapes"
            continue
        fi
        ch "INSERT INTO $TARGET ($COLUMNS)
            SELECT
                'PSEG', total_outage_count, total_affected_count, total_served_count, total_affected_percent,
                arrayMap(x -> tupleElement(x, 'name'), c),
                arrayMap(x -> CAST(NULL, 'Nullable(UInt32)'), c),
                arrayMap(x -> tupleElement(x, 'affected_count'), c),
                arrayMap(x -> tupleElement(x, 'served_count'), c),
                arrayMap(x -> tupleElement(x, 'affected_percent'), c),
                arrayMap(x -> tupleElement(x, 'etr_time'), c),
                arrayMap(x -> tupleElement(x, 'etr_confidence'), c),
                arrayMap(x -> tupleElement(x, 'name'), mu),
                arrayMap(x -> tupleElement(x, 'county_name'), mu),
                arrayMap(x -> CAST(NULL, 'Nullable(UInt32)'), mu),
                arrayMap(x -> tupleElement(x, 'affected_count'), mu),
                arrayMap(x -> tupleElement(x, 'served_count'), mu),
                arrayMap(x -> tupleElement(x, 'affected_percent'), mu),
                arrayMap(x -> tupleElement(x, 'etr_time'), mu),
                arrayMap(x -> tupleElement(x, 'etr_confidence'), mu),
                time
            FROM (
                SELECT total_outage_count, total_affected_count, total_served_count, total_affected_percent,
                       arrayFlatten(county) AS c, arrayFlatten(municipality) AS mu, time
                FROM $PSEG_SRC
                WHERE toYYYYMM(time) = $m AND $new
            )" >/dev/null
        log "PSEG $m: done"
    done
}

# ---------------------------------------------------------------------------
# JCP&L: one row per (county, town) per scrape, with the totals repeated.
# The Python exporter stamped every row with its own now(), so rows of one scrape
# can differ by a second or two: group rows into scrapes by gaps > JCPL_GAP seconds.
SCRAPES_SQL="
    SELECT time, min(time) OVER (PARTITION BY gid) AS scrape_time
    FROM (
        SELECT time, sum(new_scrape) OVER (ORDER BY time ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS gid
        FROM (
            SELECT time,
                   if(dateDiff('second',
                               lagInFrame(time, 1, toDateTime(0)) OVER (ORDER BY time ROWS BETWEEN 1 PRECEDING AND CURRENT ROW),
                               time) > $JCPL_GAP, 1, 0) AS new_scrape
            FROM (SELECT DISTINCT time FROM $JCPL_SRC)
        )
    )"

migrate_jcpl() {
    if [ "$DRY_RUN" = 1 ]; then
        log "JCPL: grouping rows of $JCPL_SRC into scrapes"
        ch "SELECT toYYYYMM(scrape_time) AS m, uniqExact(scrape_time) AS scrapes
            FROM ($SCRAPES_SQL)
            WHERE scrape_time NOT IN (SELECT time FROM $TARGET WHERE utility = 'JCPL')
            GROUP BY m ORDER BY m FORMAT TabSeparated" \
            | while IFS="$(printf '\t')" read -r m n; do log "JCPL $m: would insert $n scrapes"; done
        return
    fi

    log "JCPL: grouping rows of $JCPL_SRC into scrapes"
    ch "DROP TABLE IF EXISTS $HELPER" >/dev/null
    ch "CREATE TABLE $HELPER ENGINE = MergeTree ORDER BY time AS $SCRAPES_SQL" >/dev/null
    months=$(ch "SELECT DISTINCT toYYYYMM(scrape_time) AS m FROM $HELPER ORDER BY m FORMAT TabSeparated")
    for m in $months; do
        ch "INSERT INTO $TARGET ($COLUMNS)
            SELECT
                'JCPL', t_out, t_aff, t_srv, t_pct,
                arrayMap(x -> x.1, cs),
                arrayMap(x -> toNullable(x.2), cs),
                arrayMap(x -> x.3, cs),
                arrayMap(x -> x.4, cs),
                arrayMap(x -> x.5, cs),
                arrayMap(x -> CAST(NULL, 'Nullable(DateTime)'), cs),
                arrayMap(x -> CAST(NULL, 'Nullable(String)'), cs),
                arrayMap(x -> x.2, ms),
                arrayMap(x -> x.1, ms),
                arrayMap(x -> toNullable(x.3), ms),
                arrayMap(x -> x.4, ms),
                arrayMap(x -> x.5, ms),
                arrayMap(x -> x.6, ms),
                arrayMap(x -> x.7, ms),
                arrayMap(x -> CAST(NULL, 'Nullable(String)'), ms),
                scrape_time
            FROM (
                SELECT
                    h.scrape_time AS scrape_time,
                    any(o.total_outage_count) AS t_out, any(o.total_affected_count) AS t_aff,
                    any(o.total_served_count) AS t_srv, any(o.total_affected_percent) AS t_pct,
                    arraySort(groupUniqArray((o.county, o.county_outage_count, o.county_affected_count,
                                              o.county_served_count, o.county_affected_percent))) AS cs,
                    arraySort(groupArray((o.county, o.town, o.town_outage_count, o.town_affected_count,
                                          o.town_served_count, o.town_affected_percent, o.town_etr))) AS ms
                FROM $JCPL_SRC AS o
                INNER JOIN (SELECT time, scrape_time FROM $HELPER WHERE toYYYYMM(scrape_time) = $m) AS h
                    ON o.time = h.time
                WHERE o.time >= (SELECT min(time) FROM $HELPER WHERE toYYYYMM(scrape_time) = $m)
                  AND o.time <= (SELECT max(time) FROM $HELPER WHERE toYYYYMM(scrape_time) = $m)
                  AND h.scrape_time NOT IN (SELECT time FROM $TARGET WHERE utility = 'JCPL' AND toYYYYMM(time) = $m)
                GROUP BY h.scrape_time
            )" >/dev/null
        log "JCPL $m: done"
    done
    ch "DROP TABLE IF EXISTS $HELPER" >/dev/null
}

[ "$DO_PSEG" = 1 ] && migrate_pseg
[ "$DO_JCPL" = 1 ] && migrate_jcpl

if [ "$DRY_RUN" = 0 ]; then
    log "Rows now in $TARGET:"
    ch "SELECT utility, count() AS scrapes, min(time) AS first, max(time) AS last
        FROM $TARGET GROUP BY utility ORDER BY utility FORMAT PrettyCompactMonoBlock"
fi
log "Finished"
