import os
import sys
from datetime import date, timedelta
from functools import partial

import altair as alt
import pandas as pd
import streamlit as st

module_directory = os.path.abspath(os.path.join(os.path.dirname(__file__), os.pardir))
if module_directory not in sys.path:
    sys.path.append(module_directory)

from app.integrations.snowflake_engine import run_query  # noqa: E402

SNOWFLAKE_DATABASE = os.environ.get("SNOWFLAKE_DATABASE", "prod_customer_data")
SNOWFLAKE_SCHEMA = os.environ.get("SNOWFLAKE_SCHEMA", "dnv_integration")
ENRICHED_TABLE = f"{SNOWFLAKE_DATABASE}.{SNOWFLAKE_SCHEMA}.enriched_dnv_errors"

st.set_page_config(page_title="DNV Error Dashboard", page_icon="⚓", layout="wide")

CATEGORY_COL = "CHECK_GROUP"
DATE_COL = "INGESTION_TIME"

# Cap on rows rendered in interactive grids. The full filtered set is always available via the CSV
# download; sending tens of thousands of long-text rows to the browser in one websocket frame
# (~14 MB for the Error Details grid) stalls the UI behind a load balancer.
MAX_GRID_ROWS = 500
MAX_DETAIL_EXPANDERS = 25

# ---------------------------------------------------------------------------
# Category group mapping (from DNV DQ analysis spreadsheet)
# Maps (CHECK_NUMBER, CATEGORY template) → higher-level "Category group"
# ---------------------------------------------------------------------------

_CATEGORY_GROUP_BY_CHECK = {
    "45": "Inconsistant ROB",
    "87": "Missing fields",
    "94": "Inconsistant ARRIVAL/DEPARTURE",
    "96": "Mismatch between reported UNLOCODEs",
    "119": "Reported duration vs. voyage leg duration",
    "1030": "Inconsistant ARRIVAL/DEPARTURE",
    "1053": "Cargo changed at sea",
    "1064": "Mismatch between reported UNLOCODEs",
    "1075": "Inconsistant ARRIVAL/DEPARTURE",
    "1081": "Cargo changed at sea",
    "1104": "Mismatch between reported UNLOCODEs",
    "1115": "Inconsistant ARRIVAL/DEPARTURE",
    "1197": "Inconsistant ROB",
}

_CATEGORY_GROUP_RULES = [
    # Check 26
    ("26", "Time underway", "Total TIME_ELAPSED_SAILING deviates from calculated underway"),
    ("26", "Total time between the first", "Reporting period deviates from YTD duration"),
    ("26", "Total time elapsed reported", "Total TIME_ELAPSED deviates from reporting period"),
    # Check 37
    ("37", "No consumption is reported", "Missing consumption"),
    ("37", "Reported available fuel", "Inconsistant ROB"),
    # Check 88
    ("88", "Cargo has changed in location without or invalid", "Invalid/missing UNLOCODE"),
    ("88", "Cargo has changed while on sea passage", "Cargo changed at sea"),
    # Check 90
    ("90", "Speed", "Speed exceeding service speed"),
    ("90", "The vessel sailed", "Distance sailed while anchoring"),
    # Check 113
    ("113", "country code", "Country code"),
    ("113", "missing on the DNV UNLOCODE list", "Invalid/missing UNLOCODE"),
    ("113", "away from AIS position", "AIS position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("113", "away from reported position", "Reported position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    # Check 117
    ("117", "Historic fuel consumption", "Historic consumption lower than expected"),
    ("117", "Reported available total fuel", "Inconsistant ROB"),
    # Check 118
    ("118", "No consumption is reported", "Missing consumption"),
    ("118", "Reported available total fuel", "Mismatch between reported UNLOCODEs"),
    # Check 137
    ("137", "shorter than the position on previous event", "Reported distance vs. delta reported posistion"),
    ("137", "Reported distance of", "Reported distance vs. delta AIS posistion"),
    # Check 138
    ("138", "UN/LOCODE of", "Mismatch between reported UNLOCODEs"),
    ("138", "None of the AIS positions", "None of the AIS positions during the port leg is inside the UNLOCODE"),
    ("138", "vessel speed needed to reach", "Speed needed to reach the UNLOCODE is unrealistically high"),
    ("138", "does not have a position in the DNV", "UNLOCODE does not have coordinates in DNVs DB"),
    ("138", "reported position indicate", "Reported position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("138", "away from reported position", "Reported position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("138", "away from closest AIS position", "AIS position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("138", "AIS data indicate", "AIS position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    # Check 143
    ("143", "EEXI/EEDI technical file", "EEXI/EEDI technical file is missing"),
    ("143", "HFO-equivalent", "ME consumption larger/lower than expected"),
    # Check 175
    ("175", "does not exist in bunker record list", "Missing bunker record for BDN"),
    ("175", "ROB value for", "Missing consumption/ROB for BDN"),
    ("175", "BDN Number", "Missing consumption/ROB for BDN"),
    # Check 176
    ("176", "does not have unique BDN number", "Non-unique BDN ID"),
    ("176", "Invalid fuel type", "Invalid fuel type on BDN"),
]


def _resolve_category_group(check_number, category_text):
    cn = str(check_number)
    cat = str(category_text)
    for rule_cn, keyword, group in _CATEGORY_GROUP_RULES:
        if cn == rule_cn and keyword.lower() in cat.lower():
            return group
    if cn in _CATEGORY_GROUP_BY_CHECK:
        return _CATEGORY_GROUP_BY_CHECK[cn]
    return "Other"

# ---------------------------------------------------------------------------
# Regulatory Compliance / Emissions Connect module (per-customer dataset mapping)
# ---------------------------------------------------------------------------

# Friendly names → enriched_dnv_errors.DATASET values from the compliance DQ views,
# per customer (each customer's compliance views use different DATASET labels).
COMPLIANCE_DATASETS_BY_CUSTOMER = {
    "cmbtech": {
        "EU MRV": "Compliance Data Quality EU MRV",
        "UK MRV": "Compliance Data Quality UK MRV",
        "IMO DCS": "Compliance Data Quality DCS",
        "FuelEU": "Compliance Data Quality EU MRV",
    },
    "vitol": {
        "EU MRV": "Data Quality MRV-EU V1",
        "UK MRV": "Data Quality MRV-UK V1",
        "IMO DCS": "Data Quality DCS V1",
        "FuelEU": "Data Quality MRV-EU V1",
    },
}
REGULATORY_COMPLIANCE_ORDER = ("EU MRV", "UK MRV", "IMO DCS", "FuelEU")
EC_DATASET = "Emissions Connect Data Quality"
EC_REGIMES = {
    "CII": "CII",
    "ETS": "ETS",
    "UKETS": "UKETS",
    "FUELEU": "FUELEU",
}
EC_REGIME_ORDER = ("CII", "ETS", "UKETS", "FUELEU")
EC_REGIME_ALIASES = {
    "CII": "CII",
    "IMOCII": "CII",
    "IMO CII": "CII",
    "ETS": "ETS",
    "EUETS": "ETS",
    "EU ETS": "ETS",
    "UKETS": "UKETS",
    "UK ETS": "UKETS",
    "FUELEU": "FUELEU",
    "FUEL EU": "FUELEU",
    "FUEL_EU": "FUELEU",
}

# Exact Emissions Connect flatten used for regime counts and filters. Not customer-scoped
# in SQL — the Python side restricts to whichever customer is selected in the sidebar.
EC_QUERY = f"""
    SELECT
        NULLIF(UPPER(TRIM(g.value::STRING)), '') AS REGIME,
        e.ERROR_ID,
        e.DATASET,
        e.CHECK_GROUP                            AS ORIGINAL_CHECK_GROUP,
        e.CHECK_GROUP,
        e.CHECK_NAME,
        e.CHECK_NUMBER,
        e.SEVERITY,
        e.IMO,
        e.VESSEL_NAME,
        e.YEAR,
        e.LEG_ID,
        e.EVENT_NAME,
        e.EVENT_DATETIME::VARCHAR                AS EVENT_DATETIME,
        e.PORT_FROM_CODE,
        e.PORT_TO_CODE,
        e.DNV_STATUS,
        e.DETAILS,
        e.CUSTOMER_NAME,
        e.RECOMMENDATION,
        e.REPORT_ID,
        e.INGESTION_TIME::DATE::VARCHAR          AS INGESTION_TIME,
        e.LAST_UPDATED::DATE::VARCHAR            AS LAST_UPDATED
    FROM {ENRICHED_TABLE} e,
         LATERAL FLATTEN(
             INPUT => SPLIT(UPPER(TRIM(e.CHECK_GROUP)), '-'),
             OUTER => TRUE
         ) g
    WHERE e.DATASET = 'Emissions Connect Data Quality'
      AND e.INGESTION_TIME >= DATEADD(day, -90, CURRENT_DATE())
    ORDER BY REGIME NULLS LAST, e.VESSEL_NAME, e.CHECK_NUMBER
"""

QUERY = f"""
    SELECT
        ERROR_ID,
        FILENAME,
        INGESTION_TIME::DATE::VARCHAR         AS INGESTION_TIME,
        DATASET_ID,
        DATASET,
        CHECK_GROUP,
        CHECK_NAME,
        CHECK_NUMBER,
        DETAILS,
        EVENT_NAME,
        EVENT_DATETIME::VARCHAR               AS EVENT_DATETIME,
        IMO,
        LAST_UPDATED::DATE::VARCHAR           AS LAST_UPDATED,
        LEG_END_DATETIME::DATE::VARCHAR       AS LEG_END_DATETIME,
        LEG_ID,
        LEG_MODE,
        LEG_START_DATETIME::DATE::VARCHAR     AS LEG_START_DATETIME,
        LEG_TYPE,
        PERIOD_END_DATE::VARCHAR              AS PERIOD_END_DATE,
        PERIOD_START_DATE::VARCHAR            AS PERIOD_START_DATE,
        PORT_FROM_CODE,
        PORT_TO_CODE,
        RECOMMENDATION,
        SEVERITY,
        VESSEL_NAME,
        YEAR,
        CUSTOMER_NAME,
        SHARED_BY,
        DNV_STATUS,
        VOYAGE_NR,
        SOURCE_ID,
        REPORT_ID,
        SOURCE_DATETIME::VARCHAR              AS SOURCE_DATETIME
    FROM {ENRICHED_TABLE}
    WHERE INGESTION_TIME >= DATEADD(day, -90, CURRENT_DATE())
    ORDER BY last_updated DESC
"""

DQ_QUERY = rf"""
WITH src AS (

    SELECT
        ROW_NUMBER() OVER (ORDER BY 1) AS ROW_ID,
        CHECK_NUMBER,
        CHECK_NAME,
        DETAILS,
        DNV_STATUS,
        IMO,
        VESSEL_NAME,
        CUSTOMER_NAME AS CUSTOMER,
        LEG_ID,
        LEG_START_DATETIME AS LEG_START_TIME,
        LEG_END_DATETIME   AS LEG_END_TIME
    FROM {ENRICHED_TABLE}
    WHERE INGESTION_TIME >= DATEADD(day, -90, CURRENT_DATE())

)
, s0 AS (
    SELECT
        ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        CASE
            WHEN LENGTH(DETAILS) >= 1500
             AND RIGHT(RTRIM(DETAILS), 1) <> '.'
             AND POSITION(' .' IN REVERSE(DETAILS)) > 0
            THEN LEFT(DETAILS, LENGTH(DETAILS) - POSITION(' .' IN REVERSE(DETAILS)))
            ELSE DETAILS
        END AS T
    FROM src
)
    , s1 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\s+', ' ', 1, 0, 'c') AS T FROM s0)
    , s2 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB is missing for BDN Number )([^.<>]|\\.[^ <>])*( on )([^.<>]|\\.[^ <>])*(\\.)','\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s1)
    , s3 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( is reported in more than one ROB column at event )([^.<>]|\\.[^ <>])*(\\.)','\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s2)
    , s4 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Invalid fuel type reported on BDN )([^.<>]|\\.[^ <>])*(\\.)','\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s3)
    , s5 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Events failing: )([^.<>]|\\.[^ <>])*(\\.)','\\1<event_list>\\3', 1, 0, 'c') AS T FROM s4)
    , s6 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB value for )([^.<>]|\\.[^ <>])*( is missing on )([^.<>]|\\.[^ <>])*(\\.)','\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s5)
    , s7 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN Number )([^.<>]|\\.[^ <>])*( was reported without corresponding consumption on )([^.<>]|\\.[^ <>])*(\\.)','\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s6)
    , s8 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported on )([^.<>]|\\.[^ <>])*( does not exist in the Bunker Report)','\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s7)
    , s9 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported )([^.<>]|\\.[^ <>])*( does not exist in bunker record list)','\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s8)
    , s10 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( bunkered on )([^.<>]|\\.[^ <>])*( does not have unique BDN number)','\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s9)
    , s11 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Invalid fuel type reported on BDN )([^.<>]|\\.[^ <>])+','\\1<bdn_id>', 1, 0, 'c') AS T FROM s10)
    , s12 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '[A-Za-z0-9][A-Za-z0-9 ._%+-]*( contained in consumed BDN )','<bdn_lot>\\1', 1, 0, 'c') AS T FROM s11)
    , s13 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(consumed BDN )[^<>\\s]+','\\1<bdn_id>', 1, 0, 'c') AS T FROM s12)
    , s14 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(<bdn_lot> contained in consumed BDN <bdn_id> )(<bdn_lot> contained in consumed BDN <bdn_id> )+','\\1', 1, 0, 'c') AS T FROM s13)
    , s15 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Your unapproved BDN\\(s\\) are: )[^<>]*( Please use either)','\\1<bdn_id>\\2', 1, 0, 'c') AS T FROM s14)
    , s16 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(consumed BDN <bdn_id> )[^<>]+( Please use either)','\\1<bdn_id>\\2', 1, 0, 'c') AS T FROM s15)
    , s17 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB value for )([^.<>]|\\.[^ <>])*( is missing)','\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s16)
    , s18 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN Number )([^.<>]|\\.[^ <>])*( was reported)','\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s17)
    , s19 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported on| bunkered on| does not exist| does not have| was reported)','\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s18)
    , s20 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(on BDN )([^.<>]|\\.[^ <>])+','\\1<bdn_id>', 1, 0, 'c') AS T FROM s19)
    , s21 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{{4}}[-/]\\d{{2}}[-/]\\d{{2}}[ T]\\d{{2}}:\\d{{2}}(:\\d{{2}})?', '<date>', 1, 0, 'c') AS T FROM s20)
    , s22 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{{4}}[-/]\\d{{2}}[-/]\\d{{2}}', '<date>', 1, 0, 'c') AS T FROM s21)
    , s23 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{{1,2}}[A-Za-z]{{3}}\\d{{4}}', '<date>', 1, 0, 'c') AS T FROM s22)
    , s24 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, 'position -?\\d+\\.\\d+ and -?\\d+\\.\\d+', 'position <lat> and <lon>', 1, 0, 'c') AS T FROM s23)
    , s25 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Fuel type: )(HFO|LFO|VLSFO|ULSFO|HSFO|LSFO|MDOMGO|MDO|MGO|LNG|LPGP|LPGB|LPG|MEOH|METHANOL|ETHANOL|BIO[A-Z_]*|B100[A-Z_]*|DMA|DMB|DMZ|RME|RMG|UNKNOWN)','\\1<fuel>', 1, 0, 'c') AS T FROM s24)
    , s26 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(margin for )[A-Za-z0-9;, ]*(\\. Please)','\\1<fuel_list>\\2', 1, 0, 'c') AS T FROM s25)
    , s27 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Monitoring Plan: )[A-Za-z0-9;, ]*(\\. Please)','\\1<fuel_list>\\2', 1, 0, 'c') AS T FROM s26)
    , s28 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(total )(HFO|LFO|VLSFO|ULSFO|HSFO|LSFO|MDOMGO|MDO|MGO|LNG|LPGP|LPGB|LPG|MEOH|METHANOL|ETHANOL|BIO[A-Z_]*|B100[A-Z_]*|DMA|DMB|DMZ|RME|RMG|UNKNOWN)( consumption)','\\1<fuel>\\3', 1, 0, 'c') AS T FROM s27)
    , s29 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(UNLOCODE )([A-Z0-9]{{2,}}|[?])( at | is | does )','\\1<unlocode>\\3', 1, 0, 'c') AS T FROM s28)
    , s30 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(UN/LOCODE of )([A-Z0-9]{{2,}}|[?])','\\1<unlocode>', 1, 0, 'c') AS T FROM s29)
    , s31 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(previous UNLOCODE )([A-Z0-9]{{2,}}|[?])','\\1<unlocode>', 1, 0, 'c') AS T FROM s30)
    , s32 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '((Departure|Destination|Arrival)[a-z ]* \\()[A-Z0-9?]{{2,}}(\\))','\\1<unlocode>\\3', 1, 0, 'c') AS T FROM s31)
    , s33 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b([A-Z]{{4,}})( report on )', '<event_type>\\2', 1, 0, 'c') AS T FROM s32)
    , s34 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b(NOTES|TOTAL|OTHER|UKMRV|START|MIXED|FIRST|MONTH|SHIPS|PORTS|EVENT|VALUE)\\b', 'zz\\1zz', 1, 0, 'c') AS T FROM s33)
    , s35 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b[A-Z]{{5}}\\b', '<unlocode>', 1, 0, 'c') AS T FROM s34)
    , s36 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, 'zz([A-Z]{{5}})zz','\\1', 1, 0, 'c') AS T FROM s35)
    , s37 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(port code )N/A','\\1<unlocode>', 1, 0, 'c') AS T FROM s36)
    , s38 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(missing/incomplete: )[^.]+','\\1<field_list>', 1, 0, 'c') AS T FROM s37)
    , s39 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '-?\\d+(\\.\\d+)? ?%', '<pct>', 1, 0, 'c') AS T FROM s38)
    , s40 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '-?\\d+(\\.\\d+)?', '<number>', 1, 0, 'c') AS T FROM s39)
    , s41 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\bNaN\\b', '<number>', 1, 0, 'c') AS T FROM s40)
    , s42 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '[;|]\\s*([A-Z<])', '. \\1', 1, 0, 'c') AS T FROM s41)
    , s43 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, ' +', ' ', 1, 0, 'c') AS T FROM s42)

    , masked AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS, TRIM(T) AS DETAILS_TEMPLATE FROM s43)
, sentences AS (
    SELECT
        m.ROW_ID, m.CHECK_NUMBER, m.CHECK_NAME, m.DETAILS,
        f.INDEX                              AS SEQ,
        RTRIM(TRIM(f.VALUE::STRING), '.')    AS SENT
    FROM masked m,
         LATERAL FLATTEN(INPUT => SPLIT(m.DETAILS_TEMPLATE, '. ')) f
    WHERE RTRIM(TRIM(f.VALUE::STRING), '.') <> ''
)
, deduped AS (
    SELECT
        ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS, SENT,
        ROW_NUMBER() OVER (PARTITION BY ROW_ID ORDER BY SEQ) AS RN
    FROM (
        SELECT
            s.*,
            ROW_NUMBER() OVER (PARTITION BY s.ROW_ID, s.SENT ORDER BY s.SEQ) AS DUP
        FROM sentences s
    )
    WHERE DUP = 1
)
, openers AS (
    SELECT DISTINCT SENT FROM deduped WHERE RN = 1
)
, flagged AS (
    SELECT
        d.*,
        IFF(d.RN = 1 OR o.SENT IS NOT NULL, 1, 0) AS IS_OPENER
    FROM deduped d
    LEFT JOIN openers o ON o.SENT = d.SENT
)
, numbered AS (
    SELECT
        f.*,
        SUM(IS_OPENER) OVER (
            PARTITION BY ROW_ID ORDER BY RN
            ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS ISSUE_NO
    FROM flagged f
)
, issue AS (
    SELECT
        ROW_ID,
        CHECK_NUMBER,
        CHECK_NAME,
        ISSUE_NO,
        ANY_VALUE(DETAILS) AS DETAILS,
        ARRAY_TO_STRING(ARRAY_AGG(SENT) WITHIN GROUP (ORDER BY RN), '. ') || '.' AS CATEGORY
    FROM numbered
    GROUP BY ROW_ID, CHECK_NUMBER, CHECK_NAME, ISSUE_NO
)
SELECT
    i.ROW_ID,
    i.CHECK_NUMBER,
    i.CHECK_NAME,
    i.ISSUE_NO,
    i.CATEGORY,
    i.DETAILS AS EXAMPLE_RAW,
    s.DNV_STATUS,
    s.IMO,
    s.VESSEL_NAME,
    s.CUSTOMER,
    s.LEG_ID,
    s.LEG_START_TIME::DATE::VARCHAR AS LEG_START_TIME,
    s.LEG_END_TIME::DATE::VARCHAR   AS LEG_END_TIME
FROM issue i
INNER JOIN src s ON s.ROW_ID = i.ROW_ID
"""


@st.cache_data(ttl=600, show_spinner="Loading DNV error data from Snowflake...")
def load_data():
    df = run_query(QUERY)
    df[DATE_COL] = pd.to_datetime(df[DATE_COL], errors="coerce").dt.date
    df[CATEGORY_COL] = df[CATEGORY_COL].fillna("Uncategorized")
    df["VESSEL_NAME"] = df["VESSEL_NAME"].fillna("Unknown vessel")
    if "SEVERITY" in df.columns:
        df["SEVERITY"] = df["SEVERITY"].fillna("Unspecified")
    return df


@st.cache_data(ttl=600, show_spinner="Loading Emissions Connect flatten from Snowflake...")
def load_emissions_connect_data():
    """cmbtech + Emissions Connect Data Quality, flattened CHECK_GROUP on '-'."""
    df = run_query(EC_QUERY)
    df.columns = [c.upper() for c in df.columns]
    if DATE_COL in df.columns:
        df[DATE_COL] = pd.to_datetime(df[DATE_COL], errors="coerce").dt.date
    if "LAST_UPDATED" in df.columns:
        df["LAST_UPDATED"] = pd.to_datetime(df["LAST_UPDATED"], errors="coerce").dt.date
    if "YEAR" in df.columns:
        df["YEAR"] = pd.to_numeric(df["YEAR"], errors="coerce").astype("Int64")
    if "VESSEL_NAME" in df.columns:
        df["VESSEL_NAME"] = df["VESSEL_NAME"].fillna("Unknown vessel")
    if "REGIME" in df.columns:
        df["REGIME"] = df["REGIME"].apply(lambda v: _normalize_ec_regime(v) if pd.notna(v) and str(v).strip() else None)
    if CATEGORY_COL not in df.columns and "ORIGINAL_CHECK_GROUP" in df.columns:
        df[CATEGORY_COL] = df["ORIGINAL_CHECK_GROUP"]
    return df


def apply_filters(df, date_range, vessels, categories):
    out = df
    if date_range and len(date_range) == 2 and date_range[0] and date_range[1]:
        start, end = date_range
        out = out[(out[DATE_COL] >= start) & (out[DATE_COL] <= end)]
    if vessels:
        out = out[out["VESSEL_NAME"].isin(vessels)]
    if categories:
        out = out[out[CATEGORY_COL].isin(categories)]
    return out


def render_local_filters(scope_df, key_prefix):
    st.markdown("**Refine this view**")
    f1, f2, f3 = st.columns(3)

    customers = sorted(scope_df["CUSTOMER_NAME"].dropna().unique().tolist()) if "CUSTOMER_NAME" in scope_df.columns else []
    imos = sorted(scope_df["IMO"].dropna().astype(str).unique().tolist()) if "IMO" in scope_df.columns else []
    vessels = sorted(scope_df["VESSEL_NAME"].dropna().unique().tolist())

    sel_customers = f1.multiselect("Customer", options=customers, key=f"{key_prefix}_customer_filter")
    sel_imos = f2.multiselect("IMO", options=imos, key=f"{key_prefix}_imo_filter")
    sel_vessels = f3.multiselect("Vessel", options=vessels, key=f"{key_prefix}_vessel_filter")

    out = scope_df
    if sel_customers:
        out = out[out["CUSTOMER_NAME"].isin(sel_customers)]
    if sel_imos:
        out = out[out["IMO"].astype(str).isin(sel_imos)]
    if sel_vessels:
        out = out[out["VESSEL_NAME"].isin(sel_vessels)]
    return out


def _imo_key(value):
    if pd.isna(value):
        return None
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value).strip()
    if text.endswith(".0"):
        try:
            return str(int(float(text)))
        except ValueError:
            return text
    if text in {"", "nan", "None", "<NA>"}:
        return None
    return text


def _is_null_check_group(series):
    """CHECK_GROUP IS NULL in Snowflake; load_data maps those rows to Uncategorized."""
    text = series.astype(str).str.strip()
    return series.isna() | text.isin({"", "None", "nan", "<NA>", "Uncategorized"})


def compliance_todo_uncategorized_counts(scope_df, year_value, customer):
    """Error counts matching the typical compliance view: CHECK_GROUP IS NULL AND DNV_STATUS = TODO."""
    out = scope_df
    if CATEGORY_COL in out.columns:
        out = out[_is_null_check_group(out[CATEGORY_COL])]
    if "DNV_STATUS" in out.columns:
        out = out[out["DNV_STATUS"].astype(str) == "TODO"]
    out = _apply_year(out, year_value)
    dataset_map = COMPLIANCE_DATASETS_BY_CUSTOMER.get(customer, {})
    counts = {}
    for label, raw_name in dataset_map.items():
        if "DATASET" not in out.columns or out.empty:
            counts[label] = 0
        else:
            counts[label] = int(out["DATASET"].astype(str).str.strip().eq(raw_name).sum())
    return counts, out


def get_compliance_customer(key_prefix):
    """Return the selected customer key if Regulatory Compliance / Emissions Connect
    is mapped for it (currently cmbtech, vitol), else None."""
    selected = st.session_state.get(f"{key_prefix}_customer_filter") or []
    names = {str(name).strip().lower() for name in selected}
    if len(names) != 1:
        return None
    candidate = next(iter(names))
    return candidate if candidate in COMPLIANCE_DATASETS_BY_CUSTOMER else None


def is_compliance_module_enabled(key_prefix):
    return get_compliance_customer(key_prefix) is not None


def _norm_year_value(value):
    if pd.isna(value):
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        text = str(value).strip()
        if text.endswith(".0"):
            text = text[:-2]
        return int(text) if text.isdigit() else None


def _year_options(scope_df, datasets=None):
    if scope_df is None or scope_df.empty or "YEAR" not in scope_df.columns:
        return []
    frame = scope_df
    if datasets and "DATASET" in frame.columns:
        frame = frame[frame["DATASET"].astype(str).str.strip().isin(datasets)]
    years = sorted({y for y in (_norm_year_value(v) for v in frame["YEAR"]) if y is not None})
    return years


def _apply_year(frame, year_value):
    if year_value in (None, "All") or "YEAR" not in frame.columns:
        return frame
    want = _norm_year_value(year_value)
    if want is None:
        return frame
    return frame[frame["YEAR"].map(_norm_year_value) == want]


def _normalize_ec_regime(token):
    text = str(token).strip().upper()
    if not text:
        return None
    if text in EC_REGIME_ALIASES:
        return EC_REGIME_ALIASES[text]
    compact = text.replace(" ", "").replace("_", "")
    return EC_REGIME_ALIASES.get(compact)


def _restrict_ec_to_local_scope(ec_df, scope_df):
    """Keep flatten rows that match the current Customer / IMO / Vessel slice."""
    out = ec_df
    if scope_df is None or scope_df.empty:
        return out
    if "CUSTOMER_NAME" in out.columns and "CUSTOMER_NAME" in scope_df.columns:
        customers = set(scope_df["CUSTOMER_NAME"].dropna().astype(str).str.strip().str.lower())
        if customers:
            out = out[out["CUSTOMER_NAME"].astype(str).str.strip().str.lower().isin(customers)]
    if "IMO" in out.columns and "IMO" in scope_df.columns:
        imos = {_imo_key(v) for v in scope_df["IMO"]} - {None}
        if imos:
            out = out[out["IMO"].map(_imo_key).isin(imos)]
    if "VESSEL_NAME" in out.columns and "VESSEL_NAME" in scope_df.columns:
        vessels = set(scope_df["VESSEL_NAME"].dropna().astype(str))
        if vessels:
            out = out[out["VESSEL_NAME"].astype(str).isin(vessels)]
    return out


def emissions_connect_frame(scope_df):
    """Rows from EC_QUERY (LATERAL FLATTEN on CHECK_GROUP), scoped to local filters."""
    return _restrict_ec_to_local_scope(load_emissions_connect_data(), scope_df)


def emissions_connect_regime_counts(scope_df, year_value, statuses):
    """Row counts per regime from the flatten query — same grain as the SQL."""
    exploded = emissions_connect_frame(scope_df)
    exploded = exploded[exploded["REGIME"].isin(EC_REGIME_ORDER)]
    exploded = _apply_year(exploded, year_value)
    if statuses and "DNV_STATUS" in exploded.columns:
        exploded = exploded[exploded["DNV_STATUS"].astype(str).isin(statuses)]
    counts = {}
    id_col = "ERROR_ID" if "ERROR_ID" in exploded.columns else None
    for regime in EC_REGIME_ORDER:
        part = exploded[exploded["REGIME"] == regime]
        counts[regime] = int(part[id_col].nunique()) if id_col else int(len(part))
    return counts


def _segment_value(raw):
    if raw in (None, "All", ""):
        return None
    return raw


def render_segmented_choice(label, options, key, help_text=None, on_change=None, args=None):
    """Single-select pills (screenshot style), with radio fallback for older Streamlit."""
    kwargs = {"key": key}
    if help_text:
        kwargs["help"] = help_text
    if on_change:
        kwargs["on_change"] = on_change
        if args:
            kwargs["args"] = args
    try:
        kwargs["label_visibility"] = "collapsed"
        picked = st.pills(label, list(options), selection_mode="single", **kwargs)
        return _segment_value(picked)
    except Exception:
        radio_opts = ["All"] + list(options)
        current = st.session_state.get(key)
        if current not in radio_opts:
            st.session_state[key] = "All"
        kwargs = dict(kwargs)
        kwargs["label_visibility"] = "collapsed"
        picked = st.radio(label, radio_opts, horizontal=True, **kwargs)
        return _segment_value(picked)


def _clear_other_segment(active_key, other_key):
    val = _segment_value(st.session_state.get(active_key))
    if val and other_key in st.session_state:
        other = st.session_state[other_key]
        if isinstance(other, str) and other == "All":
            return
        st.session_state[other_key] = None if not isinstance(other, str) else "All"


def apply_regulatory_compliance_query(scope_df, regime, year_value, statuses, customer):
    """Regulatory Compliance SQL (no flatten):

    customer_name / imo / vessel are already applied on scope_df.
    check_group IS NULL
    dataset IN (the compliance DATASET values mapped for the selected customer)
    year optional
    dnv_status optional (source SQL uses TODO)
    """
    out = scope_df
    if "DATASET" not in out.columns:
        return out.iloc[0:0]
    raw = COMPLIANCE_DATASETS_BY_CUSTOMER.get(customer, {}).get(regime)
    if not raw:
        return out
    out = out[out["DATASET"].astype(str).str.strip() == raw]
    if CATEGORY_COL in out.columns:
        out = out[_is_null_check_group(out[CATEGORY_COL])]
    out = _apply_year(out, year_value)
    if statuses and "DNV_STATUS" in out.columns:
        out = out[out["DNV_STATUS"].astype(str).isin(statuses)]
    return out


def apply_emissions_connect_query(scope_df, regime, year_value, statuses):
    """Apply the user's flatten query, then Year / Regime / DNV status.

    Example match: year = 2026, dataset = Emissions Connect Data Quality,
    dnv_status = TODO, regime = CII, imo = 9743849.
    """
    out = emissions_connect_frame(scope_df)
    if regime:
        token = EC_REGIMES.get(regime, regime)
        out = out[out["REGIME"].astype(str) == token]
    out = _apply_year(out, year_value)
    if statuses and "DNV_STATUS" in out.columns:
        out = out[out["DNV_STATUS"].astype(str).isin(statuses)]
    return out


def apply_cmbtech_module_filters(scope_df, key_prefix, apply_status=True):
    customer = get_compliance_customer(key_prefix)
    if customer is None:
        return scope_df
    rc = _segment_value(st.session_state.get(f"{key_prefix}_rc_regime"))
    ec = _segment_value(st.session_state.get(f"{key_prefix}_ec_regime"))
    rc_year = st.session_state.get(f"{key_prefix}_rc_year", "All")
    ec_year = st.session_state.get(f"{key_prefix}_ec_year", "All")
    sel_status = st.session_state.get(f"{key_prefix}_dnv_status_filter") or []
    if not apply_status:
        sel_status = []

    if rc and rc in COMPLIANCE_DATASETS_BY_CUSTOMER.get(customer, {}):
        return apply_regulatory_compliance_query(scope_df, rc, rc_year, sel_status, customer)
    if ec and ec in EC_REGIMES:
        return apply_emissions_connect_query(scope_df, ec, ec_year, sel_status)
    return scope_df


def apply_cmbtech_modules(scope_df, key_prefix):
    customer = get_compliance_customer(key_prefix)
    if customer is None:
        return scope_df
    render_cmbtech_module_bar(scope_df, key_prefix, customer)
    return apply_cmbtech_module_filters(scope_df, key_prefix, apply_status=True)


def render_cmbtech_module_bar(scope_df, key_prefix, customer):
    """Screenshot-style Regulatory compliance + Emissions Connect (VLV) segmented filters."""
    dataset_map = COMPLIANCE_DATASETS_BY_CUSTOMER.get(customer, {})
    rc_years = ["All"] + [str(y) for y in _year_options(scope_df, set(dataset_map.values()))]
    ec_years = ["All"] + [str(y) for y in _year_options(scope_df, {EC_DATASET})]
    rc_counts, _ = compliance_todo_uncategorized_counts(
        scope_df, st.session_state.get(f"{key_prefix}_rc_year", "All"), customer
    )

    rc_col, ec_col = st.columns(2)
    with rc_col:
        st.markdown(
            '<p><b>Regulatory compliance</b> <span title="'
            "Matches: check_group IS NULL AND dataset = the compliance DATASET values mapped "
            f"for {customer}. FuelEU uses the same dataset as EU MRV."
            '">ⓘ</span></p>',
            unsafe_allow_html=True,
        )
        render_segmented_choice(
            "rc_regime",
            REGULATORY_COMPLIANCE_ORDER,
            key=f"{key_prefix}_rc_regime",
            help_text=(
                "EU MRV → "
                f"{dataset_map.get('EU MRV', '—')}; UK MRV → {dataset_map.get('UK MRV', '—')}; "
                f"IMO DCS → {dataset_map.get('IMO DCS', '—')}; FuelEU → {dataset_map.get('FuelEU', '—')}. "
                "Always CHECK_GROUP IS NULL."
            ),
            on_change=_clear_other_segment,
            args=(f"{key_prefix}_rc_regime", f"{key_prefix}_ec_regime"),
        )
        if f"{key_prefix}_rc_year" not in st.session_state or st.session_state[f"{key_prefix}_rc_year"] not in rc_years:
            st.session_state[f"{key_prefix}_rc_year"] = "All"
        st.selectbox("Year", rc_years, key=f"{key_prefix}_rc_year")
        rc_pick = _segment_value(st.session_state.get(f"{key_prefix}_rc_regime"))
        if rc_pick:
            st.caption("CHECK_GROUP IS NULL · DNV_STATUS = TODO — count for the selected filter only")
            st.metric(rc_pick, f"{rc_counts.get(rc_pick, 0):,}")
        else:
            st.caption("Select EU MRV, UK MRV, IMO DCS, or FuelEU to see that count.")

    with ec_col:
        st.markdown("**Emissions Connect (VLV)**")
        if f"{key_prefix}_ec_year" not in st.session_state or st.session_state[f"{key_prefix}_ec_year"] not in ec_years:
            st.session_state[f"{key_prefix}_ec_year"] = "All"
        st.selectbox("Year", ec_years, key=f"{key_prefix}_ec_year")
        st.caption("Regime")
        render_segmented_choice(
            "ec_regime",
            EC_REGIME_ORDER,
            key=f"{key_prefix}_ec_regime",
            help_text="Unique CHECK_GROUP tokens: CII, ETS, UKETS, FUELEU.",
            on_change=_clear_other_segment,
            args=(f"{key_prefix}_ec_regime", f"{key_prefix}_rc_regime"),
        )
        ec_pick = _segment_value(st.session_state.get(f"{key_prefix}_ec_regime"))
        if ec_pick:
            ec_status = st.session_state.get(f"{key_prefix}_dnv_status_filter") or []
            ec_counts = emissions_connect_regime_counts(
                scope_df,
                st.session_state.get(f"{key_prefix}_ec_year", "All"),
                ec_status,
            )
            st.caption("Distinct errors for the selected regime — Year, IMO, Vessel, and DNV status apply")
            st.metric(ec_pick, f"{ec_counts.get(ec_pick, 0):,}")
        else:
            st.caption("Select a Regime (CII, ETS, UKETS, or FUELEU) to see that count.")

    status_opts = (
        sorted(scope_df["DNV_STATUS"].dropna().astype(str).unique().tolist())
        if "DNV_STATUS" in scope_df.columns
        else []
    )
    status_key = f"{key_prefix}_dnv_status_filter"
    if status_key not in st.session_state:
        st.session_state[status_key] = ["TODO"] if "TODO" in status_opts else []
    st.multiselect(
        "DNV status",
        options=status_opts,
        key=status_key,
        help="Source SQL uses TODO. Clear this to include DONE as well.",
    )


def _norm_imo(value):
    if pd.isna(value):
        return "Unknown"
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    text = str(value).strip()
    if text.endswith(".0"):
        try:
            return str(int(float(text)))
        except ValueError:
            pass
    if text in {"nan", "None", "<NA>", ""}:
        return "Unknown"
    return text


MAX_LEG_SPAN_DAYS = 90  # cap a leg's active window so one long/bad-data leg can't blow up the explode below


def _explode_active_days(frame):
    """One row per day a leg was active, for every day in [LEG_START_TIME, LEG_END_TIME].

    A leg with no LEG_END_TIME (still open) or a bad END < START is treated as a
    single-day span on its LEG_START_TIME. Spans longer than MAX_LEG_SPAN_DAYS are
    capped so one long-running leg can't multiply the row count without bound.
    """
    work = frame.dropna(subset=["LEG_START_TIME"]).copy()
    if work.empty:
        return work.assign(LEG_DAY=pd.NaT)
    start = work["LEG_START_TIME"].dt.normalize()
    end = work["LEG_END_TIME"].fillna(work["LEG_START_TIME"]).dt.normalize()
    end = end.where(end >= start, start)
    span_days = (end - start).dt.days.clip(upper=MAX_LEG_SPAN_DAYS)
    end = start + pd.to_timedelta(span_days, unit="D")
    work["LEG_DAY"] = [pd.date_range(s, e, freq="D") for s, e in zip(start, end)]
    return work.explode("LEG_DAY", ignore_index=True)


@st.cache_data(ttl=1800, show_spinner="Categorising DNV DQ issues from Snowflake...")
def load_dq_data():
    df = run_query(DQ_QUERY)
    df.columns = [c.upper() for c in df.columns]
    df["VESSEL_NAME"] = df["VESSEL_NAME"].fillna("Unknown vessel")
    df["CUSTOMER"] = df["CUSTOMER"].fillna("Unknown customer")
    df["DNV_STATUS"] = df["DNV_STATUS"].fillna("Unspecified")
    df["CHECK_NAME"] = df["CHECK_NAME"].fillna("Unspecified check")
    df["CATEGORY"] = df["CATEGORY"].fillna("Uncategorized")
    df["IMO"] = df["IMO"].map(_norm_imo)
    df["LEG_START_TIME"] = pd.to_datetime(df["LEG_START_TIME"], errors="coerce")
    df["LEG_END_TIME"] = pd.to_datetime(df["LEG_END_TIME"], errors="coerce")
    return df


def aggregate_dq_categories(issue_df):
    grouped = issue_df.groupby(["CHECK_NUMBER", "CHECK_NAME", "CATEGORY"], dropna=False)
    agg = grouped.agg(
        OCCURRENCES=("ROW_ID", "size"),
        REPORTS_AFFECTED=("ROW_ID", "nunique"),
        EXAMPLE_RAW=("EXAMPLE_RAW", "first"),
    ).reset_index()
    total = agg["OCCURRENCES"].sum()
    agg["CHECK_TOTAL"] = agg.groupby("CHECK_NUMBER")["OCCURRENCES"].transform("sum")
    if total:
        agg["PCT_OF_ALL"] = (100.0 * agg["OCCURRENCES"] / total).round(2)
        agg["CHECK_PCT_OF_ALL"] = (100.0 * agg["CHECK_TOTAL"] / total).round(2)
    else:
        agg["PCT_OF_ALL"] = 0.0
        agg["CHECK_PCT_OF_ALL"] = 0.0
    agg["PCT_OF_CHECK"] = (100.0 * agg["OCCURRENCES"] / agg["CHECK_TOTAL"].replace(0, pd.NA)).round(2)
    agg["PCT_OF_CHECK"] = agg["PCT_OF_CHECK"].fillna(0.0)
    return agg.sort_values(["CHECK_TOTAL", "OCCURRENCES"], ascending=False)



def _selection_values(event, field):
    if event is None:
        return []
    sel = event
    if not isinstance(event, dict):
        sel = getattr(event, "selection", None)
        if sel is None and hasattr(event, "to_dict"):
            try:
                sel = event.to_dict()
            except Exception:
                sel = None
        elif hasattr(sel, "to_dict"):
            try:
                sel = sel.to_dict()
            except Exception:
                pass
    if not isinstance(sel, dict):
        return []
    payload = sel.get("selection", sel)
    if not isinstance(payload, dict):
        return []
    found = []
    for value in payload.values():
        if isinstance(value, list):
            for point in value:
                if isinstance(point, dict) and field in point and point[field] is not None:
                    found.append(str(point[field]))
        elif isinstance(value, dict) and field in value:
            raw = value[field]
            if isinstance(raw, list):
                found.extend(str(x) for x in raw if x is not None)
            elif raw is not None:
                found.append(str(raw))
    return found


def _reset_selects(*keys):
    for k in keys:
        st.session_state[k] = "All"


def _apply_chart_pick(session_key, picked):
    if not picked:
        return
    value = picked[0]
    if st.session_state.get(session_key) != value:
        st.session_state[session_key] = value
        st.rerun()


def _add_point_select(chart, name, field, active_color):
    try:
        param = alt.selection_point(name=name, fields=[field])
    except Exception:
        param = alt.selection_single(name=name, fields=[field])
    try:
        chart = chart.add_params(param)
    except AttributeError:
        chart = chart.add_selection(param)
    return chart.encode(
        color=alt.condition(param, alt.value(active_color), alt.value("#c5d4d8")),
        opacity=alt.condition(param, alt.value(1.0), alt.value(0.4)),
    )


def zn_bar_chart(
    data,
    x_col,
    y_col,
    x_title,
    y_title,
    color="#4cae8c",
    height=360,
    sort="-x",
    key=None,
    select_field=None,
    highlight=None,
):
    plot = data.copy()
    n = max(len(plot), 1)
    bar_size = max(8, min(18, int((height - 40) / n) - 6))
    if highlight is not None and select_field and select_field in plot.columns:
        plot["HL"] = plot[select_field].astype(str) == str(highlight)
        color_enc = alt.condition(alt.datum.HL, alt.value(color), alt.value("#c5d4d8"))
    else:
        color_enc = alt.value(color)
    tooltip = [
        alt.Tooltip(col, type="quantitative" if pd.api.types.is_numeric_dtype(plot[col]) else "nominal")
        for col in plot.columns
        if col != "HL"
    ]

    chart = (
        alt.Chart(plot)
        .mark_bar(cornerRadiusEnd=3, size=bar_size)
        .encode(
            x=alt.X(
                f"{x_col}:Q",
                title=x_title,
                axis=alt.Axis(format=",.0f", tickCount=5, grid=True, domain=False),
                scale=alt.Scale(nice=True, padding=4),
            ),
            y=alt.Y(
                f"{y_col}:N",
                sort=sort,
                title=y_title,
                axis=alt.Axis(grid=False, domain=False, ticks=False, labelLimit=240),
                scale=alt.Scale(paddingInner=0.28, paddingOuter=0.18),
            ),
            tooltip=tooltip,
            color=color_enc,
        )
    ).properties(height=height)
    st.altair_chart(chart, use_container_width=True, key=key)
    return []


def zn_donut_chart(data, cat_col, val_col, title, key=None, highlight=None):
    plot = data.copy()
    total = plot[val_col].sum() or 1
    plot["SHARE"] = (plot[val_col] / total * 100).round(1)
    color_enc = alt.Color(
        f"{cat_col}:N",
        title=title,
        legend=alt.Legend(orient="bottom", direction="horizontal", columns=3, title=title),
    )
    if highlight is not None:
        plot["HL"] = plot[cat_col].astype(str) == str(highlight)
        opacity_enc = alt.condition(alt.datum.HL, alt.value(1.0), alt.value(0.35))
    else:
        opacity_enc = alt.value(1.0)
    chart = (
        alt.Chart(plot)
        .mark_arc(innerRadius=62, outerRadius=108, stroke="#ffffff", strokeWidth=1.5)
        .encode(
            theta=alt.Theta(f"{val_col}:Q", stack=True, title=None),
            color=color_enc,
            opacity=opacity_enc,
            tooltip=[
                alt.Tooltip(cat_col, title=title),
                alt.Tooltip(val_col, title="Occurrences", format=","),
                alt.Tooltip("SHARE:Q", title="Share %", format=".1f"),
            ],
        )
    ).properties(height=300)
    st.altair_chart(chart, use_container_width=True, key=key)
    return []


def zn_area_chart(data, x_col, y_col, color_col=None, x_title="Leg start date", y_title="Issue occurrences", key=None):
    encode_kwargs = {
        "x": alt.X(f"{x_col}:T", title=x_title, axis=alt.Axis(format="%b %Y", grid=False, tickCount=8, labelAngle=0)),
        "y": alt.Y(
            f"{y_col}:Q",
            title=y_title,
            stack="zero" if color_col else False,
            axis=alt.Axis(format=",.0f", grid=True, domain=False, tickCount=5),
        ),
        "tooltip": [
            alt.Tooltip(x_col, type="temporal", title="Date"),
            alt.Tooltip(y_col, title="Count", format=","),
        ]
        + ([alt.Tooltip(color_col)] if color_col else []),
    }
    if color_col:
        encode_kwargs["color"] = alt.Color(
            f"{color_col}:N",
            title=color_col.replace("_", " ").title(),
        )
    chart = (
        alt.Chart(data)
        .mark_area(opacity=0.82, interpolate="monotone", line={"strokeWidth": 1.5})
        .encode(**encode_kwargs)
        .properties(height=340)
        .interactive()
    )
    st.altair_chart(chart, use_container_width=True, key=key)


def zn_line_chart(data, x_col, y_col, color_col, x_title, y_title, height=300, key=None):
    try:
        point_mark = alt.OverlayMarkDef(size=40)
    except Exception:
        point_mark = True
    chart = (
        alt.Chart(data)
        .mark_line(strokeWidth=2, point=point_mark)
        .encode(
            x=alt.X(f"{x_col}:T", title=x_title, axis=alt.Axis(format="%b %d", labelAngle=0)),
            y=alt.Y(f"{y_col}:Q", title=y_title, axis=alt.Axis(format=",.0f", grid=True, domain=False)),
            color=alt.Color(f"{color_col}:N", title=None),
            tooltip=[
                alt.Tooltip(x_col, type="temporal", title="Date"),
                alt.Tooltip(color_col),
                alt.Tooltip(y_col, title="Count", format=","),
            ],
        )
        .properties(height=height)
        .interactive()
    )
    st.altair_chart(chart, use_container_width=True, key=key)


def apply_dq_filters(dq_df, statuses, imos, vessels, customers, start_range, end_range):
    out = dq_df
    if statuses:
        out = out[out["DNV_STATUS"].isin(statuses)]
    if imos:
        out = out[out["IMO"].isin(imos)]
    if vessels:
        out = out[out["VESSEL_NAME"].isin(vessels)]
    if customers:
        out = out[out["CUSTOMER"].isin(customers)]
    if isinstance(start_range, (list, tuple)) and len(start_range) == 2 and start_range[0] and start_range[1]:
        start, end = pd.Timestamp(start_range[0]), pd.Timestamp(start_range[1])
        mask = out["LEG_START_TIME"].isna() | (
            (out["LEG_START_TIME"] >= start)
            & (out["LEG_START_TIME"] <= end + pd.Timedelta(days=1) - pd.Timedelta(seconds=1))
        )
        out = out[mask]
    if isinstance(end_range, (list, tuple)) and len(end_range) == 2 and end_range[0] and end_range[1]:
        start, end = pd.Timestamp(end_range[0]), pd.Timestamp(end_range[1])
        mask = out["LEG_END_TIME"].isna() | (
            (out["LEG_END_TIME"] >= start)
            & (out["LEG_END_TIME"] <= end + pd.Timedelta(days=1) - pd.Timedelta(seconds=1))
        )
        out = out[mask]
    return out


def render_dq_tab():
    st.subheader("DNV data-quality issue categories")
    st.caption(
        "DETAILS text is masked (BDN ids, dates, fuels, UNLOCODEs, numbers) then split into "
        "distinct issue templates. Filters below apply only to this module — Overview / "
        "Vessel Analysis / Error Details are unchanged."
    )

    if not st.session_state.get("dq_ready"):
        st.info(
            "This module runs the full DETAILS-masking / issue-split "
            "query against enriched_dnv_errors. It is cached for 30 minutes after "
            "the first load so Overview and Vessel Analysis stay fast."
        )
        if st.button("Load DNV DQ Dashboard", type="primary", key="dq_load_btn"):
            st.session_state.dq_ready = True
            st.rerun()
        return

    dq_raw = load_dq_data()
    if st.button("Refresh DQ categories", key="dq_refresh"):
        load_dq_data.clear()
        st.rerun()

    st.markdown("**Filters**")
    f1, f2, f3 = st.columns(3)
    f4, f5, f6 = st.columns(3)

    status_opts = sorted(dq_raw["DNV_STATUS"].dropna().unique().tolist())
    imo_opts = sorted(dq_raw["IMO"].dropna().unique().tolist())
    vessel_opts = sorted(dq_raw["VESSEL_NAME"].dropna().unique().tolist())
    customer_opts = sorted(dq_raw["CUSTOMER"].dropna().unique().tolist())

    sel_status = f1.multiselect("DNV Status", options=status_opts, key="dq_status_filter")
    sel_imo = f2.multiselect("IMO", options=imo_opts, key="dq_imo_filter")
    sel_vessel = f3.multiselect("Vessel name", options=vessel_opts, key="dq_vessel_filter")
    sel_customer = f4.multiselect("Customer", options=customer_opts, key="dq_customer_filter")

    start_dates = dq_raw["LEG_START_TIME"].dropna()
    end_dates = dq_raw["LEG_END_TIME"].dropna()
    start_min = start_dates.min().date() if not start_dates.empty else date.today() - timedelta(days=365)
    start_max = start_dates.max().date() if not start_dates.empty else date.today()
    end_min = end_dates.min().date() if not end_dates.empty else date.today() - timedelta(days=365)
    end_max = end_dates.max().date() if not end_dates.empty else date.today()

    sel_leg_start = f5.date_input(
        "Leg start time",
        value=(start_min, start_max),
        min_value=start_min,
        max_value=start_max,
        key="dq_leg_start_filter",
    )
    sel_leg_end = f6.date_input(
        "Leg end time",
        value=(end_min, end_max),
        min_value=end_min,
        max_value=end_max,
        key="dq_leg_end_filter",
    )
    st.caption("Leave a multiselect empty to include all values. Rows with a missing leg date are kept when a date range is set.")

    scoped = apply_dq_filters(
        dq_raw, sel_status, sel_imo, sel_vessel, sel_customer, sel_leg_start, sel_leg_end
    )
    if scoped.empty:
        st.info("No DQ issues match the current filters.")
        return

    check_opts = sorted(scoped["CHECK_NAME"].dropna().unique().tolist())
    template_opts = (
        scoped.groupby("CATEGORY").size().sort_values(ascending=False).head(40).index.astype(str).tolist()
    )
    status_drill_opts = sorted(scoped["DNV_STATUS"].dropna().unique().tolist())
    customer_drill_opts = (
        scoped.groupby("CUSTOMER").size().sort_values(ascending=False).head(40).index.astype(str).tolist()
    )
    vessel_drill_opts = (
        scoped.groupby("VESSEL_NAME").size().sort_values(ascending=False).head(40).index.astype(str).tolist()
    )

    def _ensure_opt(opts, key):
        cur = st.session_state.get(key, "All")
        if cur and cur != "All" and cur not in opts:
            return [cur] + list(opts)
        return list(opts)

    check_opts = _ensure_opt(check_opts, "dq_drill_check")
    template_opts = _ensure_opt(template_opts, "dq_drill_template")
    status_drill_opts = _ensure_opt(status_drill_opts, "dq_drill_status")
    customer_drill_opts = _ensure_opt(customer_drill_opts, "dq_drill_customer")
    vessel_drill_opts = _ensure_opt(vessel_drill_opts, "dq_drill_vessel")

    st.caption("**Drill down** — pick a value in the dropdowns. Charts, KPIs and the table all follow the same focus.")
    dc1, dc2, dc3, dc4, dc5, dc6 = st.columns([1.3, 1.5, 1, 1.1, 1.1, 0.7])
    drill_check = dc1.selectbox("Check", ["All"] + check_opts, key="dq_drill_check")
    drill_template = dc2.selectbox(
        "Issue template",
        ["All"] + template_opts,
        key="dq_drill_template",
        format_func=lambda x: x if x == "All" or len(x) <= 56 else x[:56] + "…",
    )
    drill_status = dc3.selectbox("Status", ["All"] + status_drill_opts, key="dq_drill_status")
    drill_customer = dc4.selectbox("Customer", ["All"] + customer_drill_opts, key="dq_drill_customer")
    drill_vessel = dc5.selectbox("Vessel", ["All"] + vessel_drill_opts, key="dq_drill_vessel")
    dc6.button(
        "Reset",
        key="dq_drill_reset",
        on_click=_reset_selects,
        args=("dq_drill_check", "dq_drill_template", "dq_drill_status", "dq_drill_customer", "dq_drill_vessel"),
    )

    dq_df = scoped
    if drill_check != "All":
        dq_df = dq_df[dq_df["CHECK_NAME"] == drill_check]
    if drill_template != "All":
        dq_df = dq_df[dq_df["CATEGORY"].astype(str) == drill_template]
    if drill_status != "All":
        dq_df = dq_df[dq_df["DNV_STATUS"] == drill_status]
    if drill_customer != "All":
        dq_df = dq_df[dq_df["CUSTOMER"] == drill_customer]
    if drill_vessel != "All":
        dq_df = dq_df[dq_df["VESSEL_NAME"] == drill_vessel]

    if dq_df.empty:
        st.info("No DQ issues match the current filters.")
        return

    cat_agg = aggregate_dq_categories(dq_df)
    n_issues = int(cat_agg["OCCURRENCES"].sum())
    n_templates = int(cat_agg["CATEGORY"].nunique())
    n_checks = int(cat_agg["CHECK_NAME"].nunique())
    n_errors = int(dq_df["ROW_ID"].nunique())
    n_vessels = int(dq_df["VESSEL_NAME"].nunique())

    top_row = cat_agg.iloc[0]
    top_cat_text = str(top_row["CATEGORY"])
    top_cat_short = top_cat_text[:180] + ("…" if len(top_cat_text) > 180 else "")
    top_check_text = str(top_row["CHECK_NAME"])
    st.info(
        f"The most common issue template is **{top_cat_short}** "
        f"— {int(top_row['OCCURRENCES']):,} occurrences "
        f"({top_row['PCT_OF_ALL']:.1f}% of all issues in view), "
        f"under check **{top_check_text}**."
    )

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Issue occurrences", f"{n_issues:,}")
    k2.metric("Distinct templates", f"{n_templates:,}")
    k3.metric("Checks involved", f"{n_checks:,}")
    k4.metric("Distinct DNV errors", f"{n_errors:,}")
    k5.metric("Vessels affected", f"{n_vessels:,}")
    st.caption("One DNV error can contain multiple issues when its DETAILS text is split into sentences.")

    st.markdown("---")
    st.caption("**Issue mix**")
    left, right = st.columns([1.15, 0.85])

    with left:
        st.subheader("Top issue templates")
        st.caption("Normalised DETAILS sentences. Use the Issue template dropdown above to drill in.")
        top_n_cat = st.slider("Show top N templates", 5, 40, 15, key="dq_top_n_cat")
        top_cat = cat_agg.head(top_n_cat).copy()
        top_cat["TEMPLATE"] = top_cat["CATEGORY"].astype(str).str.slice(0, 48)
        top_cat.loc[top_cat["CATEGORY"].astype(str).str.len() > 48, "TEMPLATE"] += "…"
        dup_tpl = top_cat["TEMPLATE"].duplicated(keep=False)
        top_cat.loc[dup_tpl, "TEMPLATE"] = (
            top_cat.loc[dup_tpl, "TEMPLATE"] + " · " + top_cat.loc[dup_tpl, "CHECK_NUMBER"].astype(str)
        )
        chart_cat = top_cat[["TEMPLATE", "OCCURRENCES", "PCT_OF_ALL", "CHECK_NAME", "CATEGORY", "REPORTS_AFFECTED"]]
        picked_tpl = zn_bar_chart(
            chart_cat,
            x_col="OCCURRENCES",
            y_col="TEMPLATE",
            x_title="Occurrences",
            y_title=None,
            height=max(320, min(520, 26 * len(chart_cat) + 48)),
            key="dq_chart_templates",
            select_field="CATEGORY",
            highlight=None if drill_template == "All" else drill_template,
        )
        _apply_chart_pick("dq_drill_template", picked_tpl)

    with right:
        st.subheader("Occurrences by check")
        st.caption("Which DNV checks generate the most distinct issues. Use the Check dropdown above to drill in.")
        check_counts = (
            cat_agg.groupby(["CHECK_NUMBER", "CHECK_NAME"], as_index=False)
            .agg(OCCURRENCES=("OCCURRENCES", "sum"), TEMPLATES=("CATEGORY", "nunique"))
            .sort_values("OCCURRENCES", ascending=False)
        )
        check_counts["CHECK_LABEL"] = (
            check_counts["CHECK_NUMBER"].astype(str) + " · " + check_counts["CHECK_NAME"].astype(str).str.slice(0, 36)
        )
        picked_check = zn_bar_chart(
            check_counts.head(15)[["CHECK_LABEL", "OCCURRENCES", "TEMPLATES", "CHECK_NAME"]],
            x_col="OCCURRENCES",
            y_col="CHECK_LABEL",
            x_title="Occurrences",
            y_title=None,
            color="#12586b",
            height=max(320, min(520, 26 * min(15, len(check_counts)) + 48)),
            key="dq_chart_checks",
            select_field="CHECK_NAME",
            highlight=None if drill_check == "All" else drill_check,
        )
        _apply_chart_pick("dq_drill_check", picked_check)

    st.markdown("---")
    st.caption("**Breakdown**")
    d1, d2, d3 = st.columns(3)

    with d1:
        st.subheader("By DNV status")
        st.caption("Share of issue occurrences by current DNV status. Use the Status dropdown above to drill in.")
        status_counts = (
            dq_df.groupby("DNV_STATUS").size().reset_index(name="OCCURRENCES").sort_values("OCCURRENCES", ascending=False)
        )
        picked_status = zn_donut_chart(
            status_counts,
            "DNV_STATUS",
            "OCCURRENCES",
            "DNV status",
            key="dq_chart_status",
            highlight=None if drill_status == "All" else drill_status,
        )
        _apply_chart_pick("dq_drill_status", picked_status)

    with d2:
        st.subheader("By customer")
        st.caption("Issue volume across the largest customers in view. Use the Customer dropdown above to drill in.")
        cust_counts = (
            dq_df.groupby("CUSTOMER").size().reset_index(name="OCCURRENCES").sort_values("OCCURRENCES", ascending=False)
        )
        cust_top = cust_counts.head(12)
        picked_cust = zn_bar_chart(
            cust_top,
            x_col="OCCURRENCES",
            y_col="CUSTOMER",
            x_title="Occurrences",
            y_title=None,
            color="#12586b",
            height=320,
            key="dq_chart_customer",
            select_field="CUSTOMER",
            highlight=None if drill_customer == "All" else drill_customer,
        )
        _apply_chart_pick("dq_drill_customer", picked_cust)

    with d3:
        st.subheader("By vessel")
        st.caption("Issue volume across the largest vessels in view. Use the Vessel dropdown above to drill in.")
        ves_counts = (
            dq_df.groupby("VESSEL_NAME").size().reset_index(name="OCCURRENCES").sort_values("OCCURRENCES", ascending=False)
        )
        ves_top_n = st.slider("Top N vessels", 5, 30, 12, key="dq_top_n_ves")
        ves_top = ves_counts.head(ves_top_n)
        picked_ves = zn_bar_chart(
            ves_top,
            x_col="OCCURRENCES",
            y_col="VESSEL_NAME",
            x_title="Occurrences",
            y_title=None,
            height=320,
            key="dq_chart_vessel",
            select_field="VESSEL_NAME",
            highlight=None if drill_vessel == "All" else drill_vessel,
        )
        _apply_chart_pick("dq_drill_vessel", picked_ves)

    st.markdown("---")
    st.caption("**Trend**")
    st.subheader("Issue volume over leg start time")
    st.caption("Daily issue count stacked by DNV status. Scroll to zoom, drag to pan.")
    trend = (
        dq_df.dropna(subset=["LEG_START_TIME"])
        .assign(LEG_DAY=lambda x: x["LEG_START_TIME"].dt.date)
        .groupby(["LEG_DAY", "DNV_STATUS"])
        .size()
        .reset_index(name="OCCURRENCES")
    )
    if trend.empty:
        st.info("No rows with a leg start time in the current filter.")
    else:
        trend["LEG_DAY"] = pd.to_datetime(trend["LEG_DAY"])
        zn_area_chart(trend, "LEG_DAY", "OCCURRENCES", color_col="DNV_STATUS", key="dq_trend")

    st.markdown("---")
    st.caption("**Detail**")
    st.subheader("Check x template mix")
    st.caption(
        "Each row is a categorised issue template. Darker occurrence bars mean more volume. "
        "Search to jump to a check or template."
    )
    search_dq = st.text_input("Search check name or template", key="dq_search")
    mix = cat_agg.copy()
    if search_dq:
        mask = (
            mix["CHECK_NAME"].astype(str).str.contains(search_dq, case=False, na=False)
            | mix["CATEGORY"].astype(str).str.contains(search_dq, case=False, na=False)
            | mix["CHECK_NUMBER"].astype(str).str.contains(search_dq, case=False, na=False)
        )
        mix = mix[mask]

    st.dataframe(
        mix[
            [
                "CHECK_NUMBER",
                "CHECK_NAME",
                "CATEGORY",
                "OCCURRENCES",
                "PCT_OF_ALL",
                "PCT_OF_CHECK",
                "CHECK_TOTAL",
                "CHECK_PCT_OF_ALL",
                "REPORTS_AFFECTED",
                "EXAMPLE_RAW",
            ]
        ],
        use_container_width=True,
        hide_index=True,
        column_config={
            "CATEGORY": st.column_config.TextColumn("Issue template", width="large"),
            "OCCURRENCES": st.column_config.ProgressColumn(
                "Occurrences", min_value=0, max_value=int(mix["OCCURRENCES"].max()) if not mix.empty else 1
            ),
            "PCT_OF_ALL": st.column_config.NumberColumn("% of all", format="%.2f"),
            "PCT_OF_CHECK": st.column_config.NumberColumn("% of check", format="%.2f"),
            "CHECK_TOTAL": st.column_config.NumberColumn("Check total"),
            "CHECK_PCT_OF_ALL": st.column_config.NumberColumn("Check % of all", format="%.2f"),
            "REPORTS_AFFECTED": st.column_config.NumberColumn("Reports"),
            "EXAMPLE_RAW": st.column_config.TextColumn("Example raw DETAILS", width="large"),
        },
    )

    st.download_button(
        "Download categorised issues as CSV",
        data=mix.to_csv(index=False),
        file_name="dnv_dq_categories_filtered.csv",
        mime="text/csv",
        key="dq_download",
    )

    with st.expander("Issue-level rows (filtered)"):
        st.caption(
            f"{len(dq_df):,} issue rows after filters — one row per split issue inside a DNV error. "
            f"Showing up to {MAX_GRID_ROWS:,} most recent; use the CSV download above for the aggregated view."
        )
        show_cols = [
            "CHECK_NUMBER",
            "CHECK_NAME",
            "CATEGORY",
            "DNV_STATUS",
            "IMO",
            "VESSEL_NAME",
            "CUSTOMER",
            "LEG_START_TIME",
            "LEG_END_TIME",
            "EXAMPLE_RAW",
        ]
        st.dataframe(
            dq_df[show_cols].sort_values("LEG_START_TIME", ascending=False, na_position="last").head(MAX_GRID_ROWS),
            use_container_width=True,
            hide_index=True,
        )


# ---------------------------------------------------------------------------
# Load + sidebar filters
# ---------------------------------------------------------------------------

raw_df = load_data()

st.title("DNV Error Dashboard")
st.caption("Track DNV report ingestion errors across vessels and categories. Data limited to the last 90 days.")

with st.sidebar:
    st.header("Filters")
    if st.button("Refresh data", use_container_width=True):
        load_data.clear()
        st.rerun()

    valid_dates = raw_df[DATE_COL].dropna()
    min_date = valid_dates.min() if not valid_dates.empty else date.today() - timedelta(days=30)
    max_date = valid_dates.max() if not valid_dates.empty else date.today()

    st.caption("Quick ranges")
    qr1, qr2, qr3 = st.columns(3)

    def set_quick_range(days):
        end = max_date
        start = max(min_date, end - timedelta(days=days - 1))
        st.session_state["global_date_range"] = (start, end)

    qr1.button("7d", on_click=partial(set_quick_range, 7), use_container_width=True)
    qr2.button("30d", on_click=partial(set_quick_range, 30), use_container_width=True)
    qr3.button("All", on_click=partial(set_quick_range, (max_date - min_date).days + 1), use_container_width=True)

    date_range = st.date_input(
        "Date range (Ingestion Time)",
        value=(min_date, max_date),
        min_value=min_date,
        max_value=max_date,
        key="global_date_range",
    )
    vessel_filter = st.multiselect(
        "Vessel", options=sorted(raw_df["VESSEL_NAME"].unique()), key="global_vessel_filter"
    )
    category_filter = st.multiselect(
        "Category (Check Group)", options=sorted(raw_df[CATEGORY_COL].unique()), key="global_category_filter"
    )

    st.divider()
    st.caption(f"Total rows loaded: {len(raw_df):,}")

df = apply_filters(raw_df, date_range, vessel_filter, category_filter)

vessel_cat_scoped = raw_df
if vessel_filter:
    vessel_cat_scoped = vessel_cat_scoped[vessel_cat_scoped["VESSEL_NAME"].isin(vessel_filter)]
if category_filter:
    vessel_cat_scoped = vessel_cat_scoped[vessel_cat_scoped[CATEGORY_COL].isin(category_filter)]

this_week_start = max_date - timedelta(days=6)
last_week_start = max_date - timedelta(days=13)
last_week_end = max_date - timedelta(days=7)
this_week_count = len(vessel_cat_scoped[vessel_cat_scoped[DATE_COL] >= this_week_start])
last_week_count = len(
    vessel_cat_scoped[
        (vessel_cat_scoped[DATE_COL] >= last_week_start) & (vessel_cat_scoped[DATE_COL] <= last_week_end)
    ]
)
week_delta = this_week_count - last_week_count
week_pct = (week_delta / last_week_count * 100) if last_week_count else None

m1, m2, m3, m4 = st.columns(4)
m1.metric("Errors (filtered view)", f"{len(df):,}")
m2.metric("Categories", df[CATEGORY_COL].nunique())
m3.metric("Vessels affected", df["VESSEL_NAME"].nunique())
m4.metric(
    "Last 7 days vs prior 7",
    f"{this_week_count:,}",
    delta=f"{week_delta:+,} ({week_pct:+.0f}%)" if week_pct is not None else f"{week_delta:+,}",
    delta_color="inverse",
)
st.caption(
    '"Last 7 days" always compares the most recent 7 days of ingested data against the 7 days before that, '
    "regardless of the date range selected in the sidebar."
)

tab_overview, tab_vessels, tab_details, tab_dq, tab_base_cat = st.tabs(
    ["Overview", "Vessel Analysis", "Error Details", "DNV DQ Dashboard", "Base Categories"]
)

# ---------------------------------------------------------------------------
# Overview
# ---------------------------------------------------------------------------

with tab_overview:
    tab_df = render_local_filters(df, "overview")
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        cat_opts = sorted(tab_df[CATEGORY_COL].dropna().unique().tolist())
        st.caption("**Drill down** — select a category to focus the trend charts.")
        oc1, oc2 = st.columns([2.5, 0.6])
        ov_cat = oc1.selectbox("Category", ["All"] + cat_opts, key="ov_drill_cat")
        oc2.button(
            "Reset",
            key="ov_drill_reset",
            on_click=_reset_selects,
            args=("ov_drill_cat",),
        )
        if ov_cat != "All":
            tab_df = tab_df[tab_df[CATEGORY_COL] == ov_cat]
        if tab_df.empty:
            st.info("No errors match this drill-down. Reset to see the full view.")
        else:
            cat_counts_series = tab_df.groupby(CATEGORY_COL).size().sort_values(ascending=False)
            top_cat = cat_counts_series.index[0]
            top_cat_share = cat_counts_series.iloc[0] / cat_counts_series.sum() * 100
            top3_share = cat_counts_series.head(3).sum() / cat_counts_series.sum() * 100
            st.info(
                f"**{top_cat}** is the single largest category "
                f"({top_cat_share:.0f}% of all errors in view). The top 3 categories together make up "
                f"{top3_share:.0f}% of total volume."
            )

            col1, col2 = st.columns([1, 1])

            with col1:
                st.subheader("Errors by category")
                cat_df = cat_counts_series.rename("count").reset_index()
                picked_cat = zn_bar_chart(
                    cat_df.head(12),
                    x_col="count",
                    y_col=CATEGORY_COL,
                    x_title="Errors",
                    y_title=None,
                    height=max(280, 24 * min(12, len(cat_df)) + 40),
                    key="ov_chart_category",
                    select_field=CATEGORY_COL,
                    highlight=None if ov_cat == "All" else ov_cat,
                )
                _apply_chart_pick("ov_drill_cat", picked_cat)
                with st.expander("View full category table"):
                    st.dataframe(cat_df, use_container_width=True, hide_index=True)

            with col2:
                st.subheader("Error volume over time")
                trend = tab_df.groupby(DATE_COL).size().reset_index(name="count").sort_values(DATE_COL)
                trend[DATE_COL] = pd.to_datetime(trend[DATE_COL])
                zn_area_chart(
                    trend,
                    DATE_COL,
                    "count",
                    x_title="Ingestion date",
                    y_title="Errors",
                    key="ov_area",
                )

                st.subheader("Trend by top categories")
                top5 = cat_counts_series.head(5).index
                trend_cat = (
                    tab_df[tab_df[CATEGORY_COL].isin(top5)]
                    .groupby([DATE_COL, CATEGORY_COL])
                    .size()
                    .reset_index(name="count")
                )
                trend_cat[DATE_COL] = pd.to_datetime(trend_cat[DATE_COL])
                if not trend_cat.empty:
                    zn_line_chart(
                        trend_cat,
                        DATE_COL,
                        "count",
                        CATEGORY_COL,
                        x_title="Ingestion date",
                        y_title="Errors",
                        key="ov_line",
                    )



# ---------------------------------------------------------------------------
# Vessel Analysis
# ---------------------------------------------------------------------------

with tab_vessels:
    tab_df = render_local_filters(df, "vessels")
    tab_df = apply_cmbtech_modules(tab_df, "vessels")
    if is_compliance_module_enabled("vessels"):
        st.caption(
            "These counts follow Customer / IMO / Vessel plus the Regulatory compliance or "
            "Emissions Connect segment and year, on top of the sidebar filters."
        )
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        vessel_counts_series = tab_df.groupby("VESSEL_NAME").size().sort_values(ascending=False)
        top_vessel = vessel_counts_series.index[0]
        top_vessel_share = vessel_counts_series.iloc[0] / vessel_counts_series.sum() * 100
        st.info(
            f"**{top_vessel}** has the most errors in view "
            f"({vessel_counts_series.iloc[0]:,}, {top_vessel_share:.0f}% of the filtered total)."
        )

        st.caption("**Drill down** — select a vessel. The vessel x category table follows the same focus.")
        vessel_opts = vessel_counts_series.index.tolist()
        vc1, vc2 = st.columns([3, 0.7])
        ves_focus = vc1.selectbox("Vessel", ["All"] + vessel_opts[:80], key="ves_drill_vessel")
        vc2.button(
            "Reset",
            key="ves_drill_reset",
            on_click=_reset_selects,
            args=("ves_drill_vessel",),
        )

        st.subheader("Errors by vessel")
        top_n = st.slider("Show top N vessels", min_value=5, max_value=50, value=15, key="vessel_top_n")
        ves_chart = vessel_counts_series.head(top_n).rename("count").reset_index()
        picked_ves = zn_bar_chart(
            ves_chart,
            x_col="count",
            y_col="VESSEL_NAME",
            x_title="Errors",
            y_title=None,
            height=max(320, min(560, 24 * len(ves_chart) + 48)),
            key="ves_chart_bars",
            select_field="VESSEL_NAME",
            highlight=None if ves_focus == "All" else ves_focus,
        )
        _apply_chart_pick("ves_drill_vessel", picked_ves)

        st.subheader("Vessel x Category breakdown")
        st.caption(
            "Each cell is the error count for that vessel/category pair — darker bars mean more errors. "
            "Use this to see whether problems are concentrated in a few vessels or spread across the fleet."
        )
        search_vessel = st.text_input("Search vessel name", key="vessel_search")
        pivot = pd.pivot_table(
            tab_df, index="VESSEL_NAME", columns=CATEGORY_COL, values="ERROR_ID", aggfunc="count", fill_value=0
        )
        pivot["Total"] = pivot.sum(axis=1)
        pivot = pivot.sort_values("Total", ascending=False)
        if ves_focus != "All":
            pivot = pivot[pivot.index == ves_focus]
        if search_vessel:
            pivot = pivot[pivot.index.str.contains(search_vessel, case=False, na=False)]
        category_cols = [c for c in pivot.columns if c != "Total"]
        st.dataframe(
            pivot,
            use_container_width=True,
            column_config={
                col: st.column_config.ProgressColumn(col, min_value=0, max_value=int(pivot[col].max()) or 1)
                for col in category_cols
            },
        )


# ---------------------------------------------------------------------------
# Error Details
# ---------------------------------------------------------------------------

with tab_details:
    tab_df = render_local_filters(df, "details")
    tab_df = apply_cmbtech_modules(tab_df, "details")
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        st.subheader("Drill down to individual errors")
        st.caption("Use the category filter to focus. The table and error text follow the same selection.")
        cat_detail = (
            tab_df.groupby(CATEGORY_COL).size().sort_values(ascending=False).rename("count").reset_index()
        )
        picked_det = zn_bar_chart(
            cat_detail.head(12),
            x_col="count",
            y_col=CATEGORY_COL,
            x_title="Errors",
            y_title=None,
            height=max(240, 22 * min(12, len(cat_detail)) + 40),
            key="det_chart_category",
            select_field=CATEGORY_COL,
        )
        _apply_chart_pick("detail_category", picked_det)

        d1, d2, d3 = st.columns([1, 1, 1.4])
        cat_choices = ["All"] + sorted(tab_df[CATEGORY_COL].unique().tolist())
        if st.session_state.get("detail_category") not in cat_choices:
            st.session_state.detail_category = "All"
        drill_category = d1.selectbox("Category", options=cat_choices, key="detail_category")
        detail_scope = tab_df if drill_category == "All" else tab_df[tab_df[CATEGORY_COL] == drill_category]

        drill_check = d2.selectbox(
            "Check name", options=["All"] + sorted(detail_scope["CHECK_NAME"].dropna().unique().tolist()),
            key="detail_check_name",
        )
        if drill_check != "All":
            detail_scope = detail_scope[detail_scope["CHECK_NAME"] == drill_check]

        text_search = d3.text_input("Search in error details/recommendation", key="detail_text_search")
        if text_search:
            mask = (
                detail_scope["DETAILS"].astype(str).str.contains(text_search, case=False, na=False)
                | detail_scope["RECOMMENDATION"].astype(str).str.contains(text_search, case=False, na=False)
            )
            detail_scope = detail_scope[mask]

        detail_sorted = detail_scope.sort_values(DATE_COL, ascending=False)
        n_detail = len(detail_sorted)
        if n_detail > MAX_GRID_ROWS:
            st.caption(
                f"{n_detail:,} matching error(s). Showing the {MAX_GRID_ROWS:,} most recent in the grid — "
                "narrow the filters, or download the CSV below for the full set."
            )
        else:
            st.caption(f"{n_detail:,} matching error(s) — full enriched_dnv_errors row.")
        st.dataframe(
            detail_sorted.head(MAX_GRID_ROWS),
            use_container_width=True,
            hide_index=True,
            column_config={
                "DETAILS": st.column_config.TextColumn("DETAILS", width="large"),
                "RECOMMENDATION": st.column_config.TextColumn("RECOMMENDATION", width="large"),
            },
        )

        st.markdown(f"**Full error reason / recommendation** (first {MAX_DETAIL_EXPANDERS} shown)")
        for _, row in detail_sorted.head(MAX_DETAIL_EXPANDERS).iterrows():
            label = f"{row['ERROR_ID']} — {row['VESSEL_NAME']} — {row[CATEGORY_COL]} / {row.get('CHECK_NAME', '')}"
            with st.expander(label):
                st.write(f"**Ingestion Time:** {row.get(DATE_COL, 'n/a')}")
                st.write("**Details:**")
                st.code(row.get("DETAILS") or "—", language=None)
                st.write("**Recommendation:**")
                st.code(row.get("RECOMMENDATION") or "—", language=None)

        st.download_button(
            "Download filtered errors as CSV",
            data=detail_scope.to_csv(index=False),
            file_name="dnv_errors_filtered.csv",
            mime="text/csv",
        )


# ---------------------------------------------------------------------------
# DNV DQ Dashboard
# ---------------------------------------------------------------------------

with tab_dq:
    render_dq_tab()


# ---------------------------------------------------------------------------
# Base Categories
# ---------------------------------------------------------------------------


def render_base_categories_tab():
    st.subheader("Base categories")
    st.caption(
        "DQ issue templates mapped to higher-level category groups. "
        "Uses the same DQ data as the DNV DQ Dashboard but aggregated to "
        "29 curated categories instead of raw check/template combos."
    )

    if not st.session_state.get("dq_ready"):
        st.info(
            "This tab uses the same DQ query as the DNV DQ Dashboard. "
            "Click the button to load the data."
        )
        if st.button("Load base categories", type="primary", key="bc_load_btn"):
            st.session_state.dq_ready = True
            st.rerun()
        return

    dq_raw = load_dq_data()

    dq_raw["CATEGORY_GROUP"] = dq_raw.apply(
        lambda r: _resolve_category_group(r["CHECK_NUMBER"], r["CATEGORY"]), axis=1
    )

    st.markdown("**Filters**")
    f1, f2, f3, f4 = st.columns(4)
    status_opts = sorted(dq_raw["DNV_STATUS"].dropna().unique().tolist())
    customer_opts = sorted(dq_raw["CUSTOMER"].dropna().unique().tolist())
    vessel_opts = sorted(dq_raw["VESSEL_NAME"].dropna().unique().tolist())
    group_opts = sorted(dq_raw["CATEGORY_GROUP"].dropna().unique().tolist())

    sel_status = f1.multiselect("DNV Status", options=status_opts, key="bc_status_filter")
    sel_customer = f2.multiselect("Customer", options=customer_opts, key="bc_customer_filter")
    sel_vessel = f3.multiselect("Vessel", options=vessel_opts, key="bc_vessel_filter")
    sel_group = f4.multiselect("Category group", options=group_opts, key="bc_group_filter")

    out = dq_raw
    if sel_status:
        out = out[out["DNV_STATUS"].isin(sel_status)]
    if sel_customer:
        out = out[out["CUSTOMER"].isin(sel_customer)]
    if sel_vessel:
        out = out[out["VESSEL_NAME"].isin(sel_vessel)]
    if sel_group:
        out = out[out["CATEGORY_GROUP"].isin(sel_group)]

    if out.empty:
        st.info("No issues match the current filters.")
        return

    group_agg = (
        out.groupby("CATEGORY_GROUP")
        .agg(
            OCCURRENCES=("ROW_ID", "size"),
            DISTINCT_ERRORS=("ROW_ID", "nunique"),
            VESSELS=("VESSEL_NAME", "nunique"),
            CUSTOMERS=("CUSTOMER", "nunique"),
            CHECKS=("CHECK_NUMBER", "nunique"),
        )
        .reset_index()
        .sort_values("OCCURRENCES", ascending=False)
    )
    total = group_agg["OCCURRENCES"].sum()
    group_agg["PCT"] = (100.0 * group_agg["OCCURRENCES"] / total).round(2) if total else 0.0
    group_agg["CUM_PCT"] = group_agg["PCT"].cumsum().round(2)

    n_issues = int(total)
    n_groups = int(group_agg["CATEGORY_GROUP"].nunique())
    n_vessels = int(out["VESSEL_NAME"].nunique())
    n_customers = int(out["CUSTOMER"].nunique())

    k1, k2, k3, k4 = st.columns(4)
    k1.metric("Issue occurrences", f"{n_issues:,}")
    k2.metric("Category groups", f"{n_groups:,}")
    k3.metric("Vessels affected", f"{n_vessels:,}")
    k4.metric("Customers", f"{n_customers:,}")

    top = group_agg.iloc[0]
    top3_pct = group_agg.head(3)["PCT"].sum()
    st.info(
        f"**{top['CATEGORY_GROUP']}** is the largest category group "
        f"({int(top['OCCURRENCES']):,} occurrences, {top['PCT']:.1f}%). "
        f"The top 3 groups account for {top3_pct:.0f}% of all issues."
    )

    st.markdown("---")
    st.subheader("Occurrences by category group")
    top_n_groups = st.slider("Show top N groups", 5, 30, min(15, len(group_agg)), key="bc_top_n")
    show_groups = group_agg.head(top_n_groups)
    zn_bar_chart(
        show_groups[["CATEGORY_GROUP", "OCCURRENCES", "PCT", "VESSELS", "CUSTOMERS"]],
        x_col="OCCURRENCES",
        y_col="CATEGORY_GROUP",
        x_title="Occurrences",
        y_title=None,
        height=max(320, 26 * len(show_groups) + 48),
        key="bc_chart_groups",
    )

    st.markdown("---")
    d1, d2 = st.columns(2)

    with d1:
        st.subheader("By customer")
        cust_counts = (
            out.groupby("CUSTOMER").size().reset_index(name="OCCURRENCES")
            .sort_values("OCCURRENCES", ascending=False)
        )
        zn_bar_chart(
            cust_counts.head(12),
            x_col="OCCURRENCES",
            y_col="CUSTOMER",
            x_title="Occurrences",
            y_title=None,
            color="#12586b",
            height=max(280, 26 * min(12, len(cust_counts)) + 40),
            key="bc_chart_cust",
        )

    with d2:
        st.subheader("By vessel (top 12)")
        ves_counts = (
            out.groupby("VESSEL_NAME").size().reset_index(name="OCCURRENCES")
            .sort_values("OCCURRENCES", ascending=False)
        )
        zn_bar_chart(
            ves_counts.head(12),
            x_col="OCCURRENCES",
            y_col="VESSEL_NAME",
            x_title="Occurrences",
            y_title=None,
            height=max(280, 26 * min(12, len(ves_counts)) + 40),
            key="bc_chart_ves",
        )

    st.markdown("---")
    st.subheader("Trend by category group")
    st.caption(
        "Issues per 100 legs active that day, by category group. A leg (and its issues) "
        f"counts as active on every day between its start and end time (capped at {MAX_LEG_SPAN_DAYS} "
        "days), not just its start day — so both the issue count and the leg count in the "
        "denominator cover the same population per day, and the trend reflects a real change "
        "in issue rate rather than day-to-day swings in how many legs were reported or how "
        "long individual legs ran."
    )
    issue_days = _explode_active_days(out.dropna(subset=["LEG_START_TIME"]))
    if issue_days.empty:
        st.info("No rows with a leg start time in the current filter.")
    else:
        trend = (
            issue_days.groupby(["LEG_DAY", "CATEGORY_GROUP"]).size().reset_index(name="OCCURRENCES")
        )
        legs_unique = out.dropna(subset=["LEG_START_TIME", "LEG_ID"]).drop_duplicates(subset=["LEG_ID"])
        leg_days = _explode_active_days(legs_unique)
        legs_per_day = leg_days.groupby("LEG_DAY")["LEG_ID"].nunique().rename("DISTINCT_LEGS").reset_index()

        trend = trend.merge(legs_per_day, on="LEG_DAY", how="left")
        trend["ISSUES_PER_100_LEGS"] = (
            trend["OCCURRENCES"] / trend["DISTINCT_LEGS"].replace(0, pd.NA) * 100
        ).round(2)
        trend = trend.dropna(subset=["ISSUES_PER_100_LEGS"])

        top5_groups = group_agg.head(5)["CATEGORY_GROUP"].tolist()
        trend_top = trend[trend["CATEGORY_GROUP"].isin(top5_groups)]
        if trend_top.empty:
            st.info("No rows with both a leg start time and a LEG_ID in the current filter.")
        else:
            zn_area_chart(
                trend_top,
                "LEG_DAY",
                "ISSUES_PER_100_LEGS",
                color_col="CATEGORY_GROUP",
                x_title="Date",
                y_title="Issues per 100 active legs",
                key="bc_trend",
            )

    st.markdown("---")
    st.subheader("Category group detail table")
    st.dataframe(
        group_agg[["CATEGORY_GROUP", "OCCURRENCES", "PCT", "CUM_PCT", "DISTINCT_ERRORS", "VESSELS", "CUSTOMERS", "CHECKS"]],
        use_container_width=True,
        hide_index=True,
        column_config={
            "CATEGORY_GROUP": st.column_config.TextColumn("Category group", width="large"),
            "OCCURRENCES": st.column_config.ProgressColumn(
                "Occurrences", format="%d", min_value=0, max_value=int(group_agg["OCCURRENCES"].max()) if not group_agg.empty else 1
            ),
            "PCT": st.column_config.NumberColumn("% of all", format="%.2f"),
            "CUM_PCT": st.column_config.NumberColumn("Cum %", format="%.2f"),
            "DISTINCT_ERRORS": st.column_config.NumberColumn("Distinct errors"),
            "VESSELS": st.column_config.NumberColumn("Vessels"),
            "CUSTOMERS": st.column_config.NumberColumn("Customers"),
            "CHECKS": st.column_config.NumberColumn("Checks"),
        },
    )

    with st.expander("Category group → check/template breakdown"):
        check_detail = (
            out.groupby(["CATEGORY_GROUP", "CHECK_NUMBER", "CHECK_NAME", "CATEGORY"])
            .agg(OCCURRENCES=("ROW_ID", "size"))
            .reset_index()
            .sort_values(["CATEGORY_GROUP", "OCCURRENCES"], ascending=[True, False])
        )
        st.dataframe(
            check_detail,
            use_container_width=True,
            hide_index=True,
            column_config={
                "CATEGORY_GROUP": st.column_config.TextColumn("Category group"),
                "CATEGORY": st.column_config.TextColumn("Issue template", width="large"),
            },
        )

    st.download_button(
        "Download base categories as CSV",
        data=group_agg.to_csv(index=False),
        file_name="dnv_base_categories.csv",
        mime="text/csv",
        key="bc_download",
    )


with tab_base_cat:
    render_base_categories_tab()
