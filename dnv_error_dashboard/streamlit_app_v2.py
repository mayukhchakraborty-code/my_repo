"""
DNV Error Dashboard 


Internal dashboard (Emission Analytics team + adjacent stakeholders) built on
top of prod_customer_data.dnv_integration.enriched_dnv_errors — the same
table/query used by dnv_error_dashboard/app.py (the existing Flask + browser
dashboard). This is a separate, Snowsight-native Streamlit app: it runs
inside Snowsight and uses get_active_session() instead of app.py's
interactive Snowflake login flow.

v2 adds a DNV DQ Dashboard module that runs the DETAILS-masking / issue-split
categorisation query (dnv_dq_categorise_query.sql) and visualises the resulting
issue templates with filters on DNV_STATUS, IMO, VESSEL_NAME, CUSTOMER,
LEG_START_TIME and LEG_END_TIME. Also includes per-customer Regulatory
Compliance / Emissions Connect (cmbtech, vitol), a Base Categories tab, and
an Error Details tracker CSV matching sample.tsv.

Category = CHECK_GROUP (broader grouping of DNV checks). CHECK_NAME is
surfaced as a secondary breakdown within the detail/drill-down view.

Theme: ZeroNorth deep teal/navy + green gradient (see veslink_outbound/Design.pdf).
"""

import html
from datetime import date, timedelta
from functools import partial

import altair as alt
import pandas as pd
import streamlit as st
from snowflake.snowpark.context import get_active_session

ZN_NAVY = "#0a2530"
ZN_TEAL = "#12586b"
ZN_GREEN = "#4cae8c"
ZN_PALETTE = [ZN_GREEN, ZN_TEAL, ZN_NAVY, "#7eb8a4", "#2d7a6e", "#a9e6d3", "#0a2e3a", "#5b7178"]

st.set_page_config(page_title="DNV Error Dashboard", page_icon="⚓", layout="wide")

# ---------------------------------------------------------------------------
# ZeroNorth theme (deep teal/navy + green gradient — see Design.pdf)
# ---------------------------------------------------------------------------

st.markdown(
    """
    <style>
        :root {
            --zn-navy: #0a2530;
            --zn-navy-deep: #0a2e3a;
            --zn-teal: #12586b;
            --zn-green: #4cae8c;
            --zn-mint: #e3f2ec;
            --zn-mint-soft: #eef8f4;
            --zn-card: #ffffff;
            --zn-card-alt: #f2f4f4;
            --zn-label: #12706b;
        }

        .stApp { background: linear-gradient(180deg, var(--zn-mint-soft) 0%, var(--zn-mint) 100%); }
        .block-container { padding-top: 1.5rem; }
        h1, h2, h3 { font-weight: 800; color: var(--zn-navy-deep); letter-spacing: -0.01em; }

        .zn-hero {
            background: linear-gradient(120deg, var(--zn-navy) 0%, var(--zn-teal) 55%, var(--zn-green) 100%);
            border-radius: 1rem;
            padding: 1.75rem 2rem;
            margin-bottom: 1.25rem;
            box-shadow: 0 8px 24px rgba(10, 37, 48, 0.18);
        }
        .zn-hero h1 { color: #ffffff; margin: 0; font-size: 2rem; }
        .zn-hero p { color: #d7f0e8; margin: 0.35rem 0 0 0; font-size: 0.95rem; }
        .zn-eyebrow {
            text-transform: uppercase; letter-spacing: 0.12em; font-size: 0.72rem;
            font-weight: 700; color: #a9e6d3; margin-bottom: 0.15rem;
        }

        .zn-insight {
            background: var(--zn-card);
            border-left: 4px solid var(--zn-green);
            border-radius: 0.6rem;
            padding: 0.75rem 1rem;
            margin: 0.5rem 0 1rem 0;
            color: var(--zn-navy-deep);
            font-size: 0.92rem;
            box-shadow: 0 2px 8px rgba(10, 37, 48, 0.05);
        }

        div[data-testid="stMetric"] {
            background: var(--zn-card);
            border: 1px solid rgba(18, 88, 107, 0.15);
            border-left: 4px solid var(--zn-green);
            border-radius: 0.75rem;
            padding: 0.9rem 1.1rem;
            box-shadow: 0 2px 10px rgba(10, 37, 48, 0.06);
        }

        section[data-testid="stSidebar"] {
            background: linear-gradient(180deg, var(--zn-navy) 0%, var(--zn-navy-deep) 100%);
        }
        section[data-testid="stSidebar"] * { color: #eaf6f1 !important; }
        section[data-testid="stSidebar"] div[data-baseweb="select"] > div,
        section[data-testid="stSidebar"] input {
            background-color: rgba(255, 255, 255, 0.08) !important;
            color: #ffffff !important;
        }
        section[data-testid="stSidebar"] .stButton > button {
            background: rgba(255, 255, 255, 0.10) !important;
            color: #ffffff !important;
            border: 1px solid rgba(255, 255, 255, 0.3) !important;
        }
        section[data-testid="stSidebar"] .stButton > button:hover {
            background: rgba(255, 255, 255, 0.22) !important;
            border-color: var(--zn-green) !important;
        }
        section[data-testid="stSidebar"] .stButton > button p { color: #ffffff !important; }

        /* Box tabs — separate rounded rectangles, not a connected tab bar */
        .stTabs [data-baseweb="tab-list"] {
            display: flex !important;
            gap: 12px !important;
            background: transparent !important;
            border: none !important;
            border-bottom: none !important;
            padding: 0 0 0.35rem 0 !important;
            margin: 0 !important;
        }
        .stTabs [data-baseweb="tab-highlight"],
        .stTabs [data-baseweb="tab-border"] {
            display: none !important;
            height: 0 !important;
        }
        .stTabs [data-baseweb="tab"],
        .stTabs button[role="tab"] {
            font-weight: 600 !important;
            font-size: 0.95rem !important;
            color: #3d555c !important;
            background: #e6eef0 !important;
            border: none !important;
            border-radius: 10px !important;
            padding: 0.7rem 1.55rem !important;
            margin: 0 !important;
            box-shadow: none !important;
            outline: none !important;
        }
        .stTabs [data-baseweb="tab"] p,
        .stTabs button[role="tab"] p,
        .stTabs [data-baseweb="tab"] span,
        .stTabs button[role="tab"] span {
            color: #3d555c !important;
        }
        .stTabs [data-baseweb="tab"]:hover,
        .stTabs button[role="tab"]:hover {
            background: #d5e3e6 !important;
            color: #0a2e3a !important;
        }
        .stTabs [aria-selected="true"],
        .stTabs button[aria-selected="true"] {
            background: #0a2e3a !important;
            color: #ffffff !important;
            border: none !important;
            box-shadow: none !important;
        }
        .stTabs [aria-selected="true"] p,
        .stTabs [aria-selected="true"] span,
        .stTabs [aria-selected="true"] *,
        .stTabs button[aria-selected="true"] p,
        .stTabs button[aria-selected="true"] span {
            color: #ffffff !important;
        }
        .stTabs [aria-selected="true"]:hover { color: #ffffff !important; }
        .stTabs [data-baseweb="tab-panel"] {
            padding-top: 1.25rem;
            background: transparent;
            border: none;
            border-radius: 0;
            margin-top: 0;
        }

        .zn-seg-title {
            font-size: 0.95rem; font-weight: 700; color: var(--zn-navy-deep);
            margin: 0 0 0.45rem 0;
        }
        .zn-seg-title span { color: #5b7178; font-weight: 600; font-size: 0.78rem; }

        div[data-testid="stExpander"] {
            border-radius: 0.75rem; border: 1px solid rgba(18, 88, 107, 0.15); background: var(--zn-card);
        }
        .stButton > button, .stDownloadButton > button { border-radius: 0.6rem; font-weight: 700; border: none; }
        .stButton > button[kind="primary"], .stDownloadButton > button[kind="primary"] {
            background: linear-gradient(120deg, var(--zn-teal) 0%, var(--zn-green) 100%); color: #ffffff;
        }
        div[data-testid="stDataFrame"] {
            border-radius: 0.75rem; overflow: hidden; border: 1px solid rgba(18, 88, 107, 0.15);
        }

        .zn-bar-row { display: flex; align-items: center; gap: 0.6rem; margin-bottom: 0.45rem; }
        .zn-bar-label { width: 150px; font-size: 0.82rem; color: var(--zn-navy-deep); flex-shrink: 0; }
        .zn-bar-track { flex: 1; background: rgba(18, 88, 107, 0.1); border-radius: 999px; height: 10px; overflow: hidden; }
        .zn-bar-fill { height: 100%; border-radius: 999px; background: linear-gradient(90deg, var(--zn-teal), var(--zn-green)); }
        .zn-bar-count { width: 60px; text-align: right; font-size: 0.82rem; font-weight: 700; color: var(--zn-navy-deep); }

        .zn-section-title {
            font-size: 0.72rem; font-weight: 700; letter-spacing: 0.12em;
            text-transform: uppercase; color: var(--zn-label);
            margin: 0.35rem 0 0.15rem 0;
        }

        div[data-testid="stVegaLiteChart"],
        div[data-testid="stArrowVegaLiteChart"] {
            background: var(--zn-card);
            border: 1px solid rgba(18, 88, 107, 0.15);
            border-radius: 0.75rem;
            padding: 1rem 1.15rem 0.9rem;
            box-shadow: 0 2px 10px rgba(10, 37, 48, 0.06);
            margin: 0.15rem 0 0.85rem 0;
        }
        .vega-embed { width: 100%; }
        .vega-embed details { display: none !important; }
        .vega-embed summary { display: none !important; }
    </style>
    """,
    unsafe_allow_html=True,
)

session = get_active_session()

CATEGORY_COL = "CHECK_GROUP"
DATE_COL = "INGESTION_TIME"

# Cap on rows rendered in interactive grids. The full filtered set is always
# available via CSV download.
MAX_GRID_ROWS = 500
MAX_DETAIL_EXPANDERS = 25
MAX_LEG_SPAN_DAYS = 90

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
    ("26", "Time underway", "Total TIME_ELAPSED_SAILING deviates from calculated underway"),
    ("26", "Total time between the first", "Reporting period deviates from YTD duration"),
    ("26", "Total time elapsed reported", "Total TIME_ELAPSED deviates from reporting period"),
    ("37", "No consumption is reported", "Missing consumption"),
    ("37", "Reported available fuel", "Inconsistant ROB"),
    ("88", "Cargo has changed in location without or invalid", "Invalid/missing UNLOCODE"),
    ("88", "Cargo has changed while on sea passage", "Cargo changed at sea"),
    ("90", "Speed", "Speed exceeding service speed"),
    ("90", "The vessel sailed", "Distance sailed while anchoring"),
    ("113", "country code", "Country code"),
    ("113", "missing on the DNV UNLOCODE list", "Invalid/missing UNLOCODE"),
    ("113", "away from AIS position", "AIS position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("113", "away from reported position", "Reported position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("117", "Historic fuel consumption", "Historic consumption lower than expected"),
    ("117", "Reported available total fuel", "Inconsistant ROB"),
    ("118", "No consumption is reported", "Missing consumption"),
    ("118", "Reported available total fuel", "Mismatch between reported UNLOCODEs"),
    ("137", "shorter than the position on previous event", "Reported distance vs. delta reported posistion"),
    ("137", "Reported distance of", "Reported distance vs. delta AIS posistion"),
    ("138", "UN/LOCODE of", "Mismatch between reported UNLOCODEs"),
    ("138", "None of the AIS positions", "None of the AIS positions during the port leg is inside the UNLOCODE"),
    ("138", "vessel speed needed to reach", "Speed needed to reach the UNLOCODE is unrealistically high"),
    ("138", "does not have a position in the DNV", "UNLOCODE does not have coordinates in DNVs DB"),
    ("138", "reported position indicate", "Reported position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("138", "away from reported position", "Reported position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("138", "away from closest AIS position", "AIS position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("138", "AIS data indicate", "AIS position at ARRIVAL/DEPARTURE vs. UNLOCODE"),
    ("143", "EEXI/EEDI technical file", "EEXI/EEDI technical file is missing"),
    ("143", "HFO-equivalent", "ME consumption larger/lower than expected"),
    ("175", "does not exist in bunker record list", "Missing bunker record for BDN"),
    ("175", "ROB value for", "Missing consumption/ROB for BDN"),
    ("175", "BDN Number", "Missing consumption/ROB for BDN"),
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

# Exact Emissions Connect flatten used for regime counts and filters. Not
# customer-scoped in SQL — Python restricts to the selected customer.
EC_QUERY = """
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
    FROM prod_customer_data.dnv_integration.enriched_dnv_errors e,
         LATERAL FLATTEN(
             INPUT => SPLIT(UPPER(TRIM(e.CHECK_GROUP)), '-'),
             OUTER => TRUE
         ) g
    WHERE e.DATASET = 'Emissions Connect Data Quality'
    ORDER BY REGIME NULLS LAST, e.VESSEL_NAME, e.CHECK_NUMBER
"""

QUERY = """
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
    FROM prod_customer_data.dnv_integration.enriched_dnv_errors
    WHERE INGESTION_TIME >= DATEADD(day, -90, CURRENT_DATE())
    ORDER BY last_updated DESC
"""

# Categorisation query from dnv_dq_categorise_query.sql, with dimension columns
# carried through from the source table so the DQ dashboard can filter on
# DNV_STATUS / IMO / VESSEL_NAME / CUSTOMER / LEG_START_TIME / LEG_END_TIME.
# Intermediate masking + issue-split CTEs are unchanged; the final SELECT
# returns one row per issue (instead of the fully rolled-up aggregate) so
# Streamlit can re-aggregate after the user applies filters.
DQ_QUERY = r"""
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
    FROM prod_customer_data.dnv_integration.enriched_dnv_errors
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
        REGEXP_REPLACE(T, '(ROB is missing for BDN Number )([^.<>]|\\.[^ <>])*( on )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s1)
    , s3 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( is reported in more than one ROB column at event )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s2)
    , s4 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Invalid fuel type reported on BDN )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s3)
    , s5 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Events failing: )([^.<>]|\\.[^ <>])*(\\.)', '\\1<event_list>\\3', 1, 0, 'c') AS T FROM s4)
    , s6 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB value for )([^.<>]|\\.[^ <>])*( is missing on )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s5)
    , s7 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN Number )([^.<>]|\\.[^ <>])*( was reported without corresponding consumption on )([^.<>]|\\.[^ <>])*(\\.)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s6)
    , s8 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported on )([^.<>]|\\.[^ <>])*( does not exist in the Bunker Report)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s7)
    , s9 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported )([^.<>]|\\.[^ <>])*( does not exist in bunker record list)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s8)
    , s10 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( bunkered on )([^.<>]|\\.[^ <>])*( does not have unique BDN number)', '\\1<bdn_id>\\3<date>\\5', 1, 0, 'c') AS T FROM s9)
    , s11 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Invalid fuel type reported on BDN )([^.<>]|\\.[^ <>])+', '\\1<bdn_id>', 1, 0, 'c') AS T FROM s10)
    , s12 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '[A-Za-z0-9][A-Za-z0-9 ._%+-]*( contained in consumed BDN )', '<bdn_lot>\\1', 1, 0, 'c') AS T FROM s11)
    , s13 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(consumed BDN )[^<>\\s]+', '\\1<bdn_id>', 1, 0, 'c') AS T FROM s12)
    , s14 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(<bdn_lot> contained in consumed BDN <bdn_id> )(<bdn_lot> contained in consumed BDN <bdn_id> )+', '\\1', 1, 0, 'c') AS T FROM s13)
    , s15 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Your unapproved BDN\\(s\\) are: )[^<>]*( Please use either)', '\\1<bdn_id>\\2', 1, 0, 'c') AS T FROM s14)
    , s16 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(consumed BDN <bdn_id> )[^<>]+( Please use either)', '\\1<bdn_id>\\2', 1, 0, 'c') AS T FROM s15)
    , s17 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(ROB value for )([^.<>]|\\.[^ <>])*( is missing)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s16)
    , s18 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN Number )([^.<>]|\\.[^ <>])*( was reported)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s17)
    , s19 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(BDN )([^.<>]|\\.[^ <>])*( reported on| bunkered on| does not exist| does not have| was reported)', '\\1<bdn_id>\\3', 1, 0, 'c') AS T FROM s18)
    , s20 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(on BDN )([^.<>]|\\.[^ <>])+', '\\1<bdn_id>', 1, 0, 'c') AS T FROM s19)
    , s21 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{4}[-/]\\d{2}[-/]\\d{2}[ T]\\d{2}:\\d{2}(:\\d{2})?', '<date>', 1, 0, 'c') AS T FROM s20)
    , s22 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{4}[-/]\\d{2}[-/]\\d{2}', '<date>', 1, 0, 'c') AS T FROM s21)
    , s23 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\d{1,2}[A-Za-z]{3}\\d{4}', '<date>', 1, 0, 'c') AS T FROM s22)
    , s24 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, 'position -?\\d+\\.\\d+ and -?\\d+\\.\\d+', 'position <lat> and <lon>', 1, 0, 'c') AS T FROM s23)
    , s25 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Fuel type: )(HFO|LFO|VLSFO|ULSFO|HSFO|LSFO|MDOMGO|MDO|MGO|LNG|LPGP|LPGB|LPG|MEOH|METHANOL|ETHANOL|BIO[A-Z_]*|B100[A-Z_]*|DMA|DMB|DMZ|RME|RMG|UNKNOWN)', '\\1<fuel>', 1, 0, 'c') AS T FROM s24)
    , s26 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(margin for )[A-Za-z0-9;, ]*(\\. Please)', '\\1<fuel_list>\\2', 1, 0, 'c') AS T FROM s25)
    , s27 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(Monitoring Plan: )[A-Za-z0-9;, ]*(\\. Please)', '\\1<fuel_list>\\2', 1, 0, 'c') AS T FROM s26)
    , s28 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(total )(HFO|LFO|VLSFO|ULSFO|HSFO|LSFO|MDOMGO|MDO|MGO|LNG|LPGP|LPGB|LPG|MEOH|METHANOL|ETHANOL|BIO[A-Z_]*|B100[A-Z_]*|DMA|DMB|DMZ|RME|RMG|UNKNOWN)( consumption)', '\\1<fuel>\\3', 1, 0, 'c') AS T FROM s27)
    , s29 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(UNLOCODE )([A-Z0-9]{2,}|\\?)( at | is | does )', '\\1<unlocode>\\3', 1, 0, 'c') AS T FROM s28)
    , s30 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(UN/LOCODE of )([A-Z0-9]{2,}|\\?)', '\\1<unlocode>', 1, 0, 'c') AS T FROM s29)
    , s31 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(previous UNLOCODE )([A-Z0-9]{2,}|\\?)', '\\1<unlocode>', 1, 0, 'c') AS T FROM s30)
    , s32 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '((Departure|Destination|Arrival)[a-z ]* \\()[A-Z0-9?]{2,}(\\))', '\\1<unlocode>\\3', 1, 0, 'c') AS T FROM s31)
    , s33 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b([A-Z]{4,})( report on )', '<event_type>\\2', 1, 0, 'c') AS T FROM s32)
    , s34 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b(NOTES|TOTAL|OTHER|UKMRV|START|MIXED|FIRST|MONTH|SHIPS|PORTS|EVENT|VALUE)\\b', 'zz\\1zz', 1, 0, 'c') AS T FROM s33)
    , s35 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '\\b[A-Z]{5}\\b', '<unlocode>', 1, 0, 'c') AS T FROM s34)
    , s36 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, 'zz([A-Z]{5})zz', '\\1', 1, 0, 'c') AS T FROM s35)
    , s37 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(port code )N/A', '\\1<unlocode>', 1, 0, 'c') AS T FROM s36)
    , s38 AS (SELECT ROW_ID, CHECK_NUMBER, CHECK_NAME, DETAILS,
        REGEXP_REPLACE(T, '(missing/incomplete: )[^.]+', '\\1<field_list>', 1, 0, 'c') AS T FROM s37)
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
    df = session.sql(QUERY).to_pandas()
    df[DATE_COL] = pd.to_datetime(df[DATE_COL], errors="coerce").dt.date
    df[CATEGORY_COL] = df[CATEGORY_COL].fillna("Uncategorized")
    df["VESSEL_NAME"] = df["VESSEL_NAME"].fillna("Unknown vessel")
    if "SEVERITY" in df.columns:
        df["SEVERITY"] = df["SEVERITY"].fillna("Unspecified")
    if "YEAR" in df.columns:
        df["YEAR"] = pd.to_numeric(df["YEAR"], errors="coerce").astype("Int64")
    return df


@st.cache_data(ttl=600, show_spinner="Loading Emissions Connect flatten from Snowflake...")
def load_emissions_connect_data():
    """cmbtech + Emissions Connect Data Quality, flattened CHECK_GROUP on '-'."""
    df = session.sql(EC_QUERY).to_pandas()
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
    """Per-tab Customer / IMO / Vessel filters, layered on top of the sidebar filters.

    Option lists are distinct values pulled straight from the data (sorted, so
    they're easy to scan) — each st.multiselect widget already lets you type
    to search within its own option list.
    """
    st.markdown("**Refine this view**")
    f1, f2, f3 = st.columns(3)

    customers = sorted(scope_df["CUSTOMER_NAME"].dropna().unique().tolist()) if "CUSTOMER_NAME" in scope_df.columns else []
    imos = sorted({_imo_key(v) for v in scope_df["IMO"]} - {None}) if "IMO" in scope_df.columns else []
    vessels = sorted(scope_df["VESSEL_NAME"].dropna().unique().tolist())

    sel_customers = f1.multiselect("Customer", options=customers, key=f"{key_prefix}_customer_filter")
    sel_imos = f2.multiselect("IMO", options=imos, key=f"{key_prefix}_imo_filter")
    sel_vessels = f3.multiselect("Vessel", options=vessels, key=f"{key_prefix}_vessel_filter")

    out = scope_df
    if sel_customers:
        out = out[out["CUSTOMER_NAME"].isin(sel_customers)]
    if sel_imos:
        out = out[out["IMO"].map(_imo_key).isin(sel_imos)]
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


def compliance_todo_uncategorized_counts(scope_df, year_value="All", customer=None):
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


def is_cmbtech_compliance_enabled(key_prefix):
    """True when exactly one mapped compliance customer is selected in local filters."""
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
    dataset = the compliance DATASET value mapped for the selected customer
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


def cmbtech_trend_scope(scope_df, key_prefix):
    """Same module slice as the selected card, but keep TODO and DONE for the chart."""
    return apply_cmbtech_module_filters(scope_df, key_prefix, apply_status=False)


def cmbtech_slice_label(key_prefix):
    rc = _segment_value(st.session_state.get(f"{key_prefix}_rc_regime"))
    ec = _segment_value(st.session_state.get(f"{key_prefix}_ec_regime"))
    if rc:
        year = st.session_state.get(f"{key_prefix}_rc_year", "All")
        return f"Regulatory compliance · {rc} · year {year}"
    if ec:
        year = st.session_state.get(f"{key_prefix}_ec_year", "All")
        return f"Emissions Connect · {ec} · year {year}"
    return "Customer / IMO / Vessel only (no compliance segment selected)"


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
            '<p class="zn-seg-title">Regulatory compliance <span title="'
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
        st.markdown('<p class="zn-seg-title">Emissions Connect (VLV)</p>', unsafe_allow_html=True)
        if f"{key_prefix}_ec_year" not in st.session_state or st.session_state[f"{key_prefix}_ec_year"] not in ec_years:
            st.session_state[f"{key_prefix}_ec_year"] = "All"
        st.selectbox("Year", ec_years, key=f"{key_prefix}_ec_year")
        regime_opts = ["All"] + list(EC_REGIME_ORDER)
        if f"{key_prefix}_ec_regime" not in st.session_state or st.session_state[f"{key_prefix}_ec_regime"] not in regime_opts:
            st.session_state[f"{key_prefix}_ec_regime"] = "All"
        st.selectbox(
            "Regime",
            regime_opts,
            key=f"{key_prefix}_ec_regime",
            help="Unique CHECK_GROUP tokens: CII, ETS, UKETS, FUELEU.",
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


def _event_week(frame):
    work = frame.copy()
    ingested = pd.to_datetime(work[DATE_COL], errors="coerce") if DATE_COL in work.columns else pd.NaT
    if "LAST_UPDATED" in work.columns:
        work["_EVENT_DT"] = pd.to_datetime(work["LAST_UPDATED"], errors="coerce").fillna(ingested)
    else:
        work["_EVENT_DT"] = ingested
    work = work.dropna(subset=["_EVENT_DT"])
    if work.empty:
        return work
    work["WEEK_START"] = work["_EVENT_DT"].dt.to_period("W-SUN").dt.start_time
    return work


def weekly_open_solved_trend(frame):
    """Weekly Open (TODO) vs Solved (DONE) for whatever rows the filters left in."""
    empty = pd.DataFrame(columns=["WEEK_START", "STATUS", "count"])
    if frame is None or frame.empty:
        return empty
    work = _event_week(frame)
    if work.empty or "DNV_STATUS" not in work.columns:
        return empty
    work["STATUS"] = work["DNV_STATUS"].astype(str).str.strip().str.upper().map(
        {"TODO": "Open (TODO)", "DONE": "Solved (DONE)"}
    )
    work = work.dropna(subset=["STATUS"])
    if work.empty:
        return empty
    if "ERROR_ID" in work.columns:
        work = work.drop_duplicates(subset=["ERROR_ID", "STATUS", "WEEK_START"])
        agg = work.groupby(["WEEK_START", "STATUS"])["ERROR_ID"].nunique().reset_index(name="count")
    else:
        agg = work.groupby(["WEEK_START", "STATUS"]).size().reset_index(name="count")
    weeks = pd.DatetimeIndex(sorted(agg["WEEK_START"].unique()))
    grid = pd.MultiIndex.from_product(
        [weeks, ["Open (TODO)", "Solved (DONE)"]],
        names=["WEEK_START", "STATUS"],
    )
    return (
        agg.set_index(["WEEK_START", "STATUS"])
        .reindex(grid, fill_value=0)
        .reset_index()
        .sort_values(["WEEK_START", "STATUS"])
    )


def render_error_reduction_trend(frame, zoom_key, slice_label=None):
    """One dynamic chart: Open vs Solved. Filter changes reshape the two lines."""
    st.subheader("Error reduction week over week")
    st.caption(
        "One graph, two lines for the filter you selected. "
        "Circles / solid = Open (TODO). Squares / dashed = Solved (DONE). "
        + (f"Now showing: {slice_label}. " if slice_label else "")
        + "A falling open line and a rising solved line means that slice is being cleared. "
        "Week is last updated date, or ingestion date if that is missing."
    )
    trend = weekly_open_solved_trend(frame)
    if trend.empty:
        st.info("No dated Open / Solved rows in the current filter.")
        return

    latest = trend["WEEK_START"].max()
    prior = trend.loc[trend["WEEK_START"] < latest, "WEEK_START"].max()
    open_now = int(trend.loc[(trend["STATUS"] == "Open (TODO)") & (trend["WEEK_START"] == latest), "count"].sum())
    solved_now = int(trend.loc[(trend["STATUS"] == "Solved (DONE)") & (trend["WEEK_START"] == latest), "count"].sum())
    open_prev = (
        int(trend.loc[(trend["STATUS"] == "Open (TODO)") & (trend["WEEK_START"] == prior), "count"].sum())
        if pd.notna(prior)
        else None
    )
    m1, m2, m3 = st.columns(3)
    m1.metric("Open (TODO)", f"{open_now:,}")
    m2.metric("Solved (DONE)", f"{solved_now:,}")
    m3.metric(
        "Open this week vs last week",
        f"{open_now:,}",
        delta=f"{open_now - open_prev:+,}" if open_prev is not None else None,
        delta_color="inverse",
    )

    zoom = zn_chart_toolbar(zoom_key)
    domain = _time_domain(trend["WEEK_START"], zoom)
    x_kw = {
        "title": "Week starting",
        "axis": alt.Axis(format="%b %d", labelAngle=0),
    }
    if domain:
        x_kw["scale"] = alt.Scale(domain=domain)
    chart = (
        alt.Chart(trend)
        .mark_line(strokeWidth=2.5)
        .encode(
            x=alt.X("WEEK_START:T", **x_kw),
            y=alt.Y("count:Q", title="Errors", axis=alt.Axis(format=",", grid=True, domain=False)),
            color=alt.Color(
                "STATUS:N",
                title=None,
                scale=alt.Scale(
                    domain=["Open (TODO)", "Solved (DONE)"],
                    range=[ZN_TEAL, ZN_GREEN],
                ),
            ),
            strokeDash=alt.StrokeDash(
                "STATUS:N",
                scale=alt.Scale(
                    domain=["Open (TODO)", "Solved (DONE)"],
                    range=[[0], [6, 4]],
                ),
                legend=None,
            ),
        )
    )
    points = (
        alt.Chart(trend)
        .mark_point(size=90, filled=True)
        .encode(
            x=alt.X("WEEK_START:T"),
            y=alt.Y("count:Q"),
            color=alt.Color(
                "STATUS:N",
                scale=alt.Scale(
                    domain=["Open (TODO)", "Solved (DONE)"],
                    range=[ZN_TEAL, ZN_GREEN],
                ),
                legend=None,
            ),
            shape=alt.Shape(
                "STATUS:N",
                title=None,
                scale=alt.Scale(
                    domain=["Open (TODO)", "Solved (DONE)"],
                    range=["circle", "square"],
                ),
            ),
            tooltip=[
                alt.Tooltip("WEEK_START:T", title="Week"),
                alt.Tooltip("STATUS:N", title="Status"),
                alt.Tooltip("count:Q", title="Errors", format=","),
            ],
        )
    )
    layered = chart + points
    try:
        layered = layered.interactive()
    except Exception:
        pass
    _zn_show(layered, 340, key=zoom_key)


def render_ranked_bars(counts_series, top_n=8):
    """Small horizontal 'progress bar' ranking — used for quick, readable breakdowns."""
    total = counts_series.sum()
    max_val = counts_series.max() if len(counts_series) else 1
    rows = []
    for label, count in counts_series.head(top_n).items():
        pct_of_max = (count / max_val * 100) if max_val else 0
        pct_of_total = (count / total * 100) if total else 0
        short_label = (str(label)[:22] + "…") if len(str(label)) > 22 else str(label)
        rows.append(
            f'<div class="zn-bar-row">'
            f'<div class="zn-bar-label" title="{label}">{short_label}</div>'
            f'<div class="zn-bar-track"><div class="zn-bar-fill" style="width:{pct_of_max:.1f}%"></div></div>'
            f'<div class="zn-bar-count">{count:,} ({pct_of_total:.0f}%)</div>'
            f"</div>"
        )
    st.markdown("".join(rows), unsafe_allow_html=True)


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


def _explode_active_days(frame):
    """One row per day a leg was active, for every day in [LEG_START_TIME, LEG_END_TIME]."""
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


TRACKER_COLUMNS = [
    "Week",
    "Client",
    "Portal",
    "Vessel",
    "IMO",
    "Error Type",
    "Regulatory",
    "Leg Start",
    "Leg End",
    "Scope",
    "Route",
    "Error Description",
    "Root-Cause Bucket",
    "Owner",
    "Status",
    "Date Opened",
    "Date Resolved",
    "TAT",
    "Linear",
    "Remark",
]


def _tracker_cell(row, *names):
    for name in names:
        if name not in row.index:
            continue
        value = row.get(name)
        if pd.isna(value):
            continue
        text = str(value).strip()
        if text in {"", "nan", "None", "<NA>"}:
            continue
        return text
    return ""


def build_tracker_export(detail_df, key_prefix="details"):
    """sample.tsv column layout. Only 1:1 fields from the current filtered errors are filled."""
    rc = _segment_value(st.session_state.get(f"{key_prefix}_rc_regime"))
    ec = _segment_value(st.session_state.get(f"{key_prefix}_ec_regime"))
    selected_reg = rc or ec
    rows = []
    for _, row in detail_df.iterrows():
        regulatory = _tracker_cell(row, "LEG_MODE", "REGIME")
        if not regulatory and selected_reg:
            regulatory = selected_reg
        imo = _tracker_cell(row, "IMO")
        if imo:
            imo = _norm_imo(imo)
            if imo == "Unknown":
                imo = ""
        rows.append(
            {
                "Week": "",
                "Client": _tracker_cell(row, "CUSTOMER_NAME", "CUSTOMER"),
                "Portal": "DNV",
                "Vessel": _tracker_cell(row, "VESSEL_NAME"),
                "IMO": imo,
                "Error Type": _tracker_cell(row, "CHECK_NAME"),
                "Regulatory": regulatory,
                "Leg Start": _tracker_cell(row, "LEG_START_DATETIME", "LEG_START_TIME"),
                "Leg End": _tracker_cell(row, "LEG_END_DATETIME", "LEG_END_TIME"),
                "Scope": "",
                "Route": "",
                "Error Description": _tracker_cell(row, "DETAILS"),
                "Root-Cause Bucket": "",
                "Owner": "",
                "Status": "",
                "Date Opened": "",
                "Date Resolved": "",
                "TAT": "",
                "Linear": "",
                "Remark": "",
            }
        )
    return pd.DataFrame(rows, columns=TRACKER_COLUMNS)


@st.cache_data(ttl=1800, show_spinner="Categorising DNV DQ issues from Snowflake...")
def load_dq_data():
    """Run the DETAILS-masking / issue-split query; one row per distinct issue."""
    df = session.sql(DQ_QUERY).to_pandas()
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
    """Recompute the original SQL output grain after Streamlit filters are applied."""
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


def _zn_style(chart, height, padding=None):
    """Shared ZeroNorth chart chrome: no Vega border, padded axes, muted grid."""
    pad = padding or {"left": 8, "right": 20, "top": 12, "bottom": 16}
    return (
        chart.properties(
            height=height,
            padding=pad,
            autosize={"type": "fit", "contains": "padding"},
        )
        .configure_view(strokeWidth=0, fill="#ffffff")
        .configure_axis(
            gridColor="#e6eef0",
            gridOpacity=1,
            domainColor="#c5d4d8",
            tickColor="#c5d4d8",
            labelColor="#5b7178",
            titleColor="#0a2e3a",
            labelFontSize=11,
            titleFontSize=11,
            titleFontWeight=700,
            titlePadding=10,
            labelPadding=6,
            ticks=True,
            labelLimit=260,
        )
        .configure_legend(
            titleColor="#0a2e3a",
            labelColor="#5b7178",
            titleFontWeight=700,
            titleFontSize=11,
            labelFontSize=11,
            orient="bottom",
            direction="horizontal",
            columns=4,
            padding=6,
            symbolSize=80,
            offset=8,
        )
    )


def _zn_show(chart, height, padding=None, key=None, on_select=False):
    """Render an Altair chart. on_select is ignored: Snowsight Streamlit raises if
    the spec has no params after Altair configure_* theming."""
    styled = _zn_style(chart, height, padding=padding)
    kwargs = {"use_container_width": True}
    if key:
        kwargs["key"] = key
    try:
        return st.altair_chart(styled, theme=None, **kwargs)
    except TypeError:
        return st.altair_chart(styled, **kwargs)


def _selection_values(event, field):
    """Read a clicked bar/slice from st.altair_chart(on_select=...) across Streamlit versions."""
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
    """Callback: set widget keys before they are instantiated on the next run."""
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
    color=ZN_GREEN,
    height=360,
    sort="-x",
    key=None,
    select_field=None,
    highlight=None,
):
    """Interactive horizontal bar: hover tooltips, click-to-select, optional drill highlight."""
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
                axis=alt.Axis(format=",", tickCount=5, grid=True, domain=False),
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
    )
    _zn_show(
        chart,
        height,
        padding={"left": 4, "right": 24, "top": 10, "bottom": 18},
        key=key,
    )
    return []


def zn_donut_chart(data, cat_col, val_col, title, key=None, highlight=None):
    plot = data.copy()
    total = plot[val_col].sum() or 1
    plot["SHARE"] = (plot[val_col] / total * 100).round(1)
    if highlight is not None:
        plot["HL"] = plot[cat_col].astype(str) == str(highlight)
        color_enc = alt.Color(
            f"{cat_col}:N",
            title=title,
            scale=alt.Scale(range=ZN_PALETTE),
            legend=alt.Legend(orient="bottom", direction="horizontal", columns=3, title=title),
        )
        opacity_enc = alt.condition(alt.datum.HL, alt.value(1.0), alt.value(0.35))
    else:
        color_enc = alt.Color(
            f"{cat_col}:N",
            title=title,
            scale=alt.Scale(range=ZN_PALETTE),
            legend=alt.Legend(orient="bottom", direction="horizontal", columns=3, title=title),
        )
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
    )
    _zn_show(chart, 300, padding={"left": 12, "right": 12, "top": 8, "bottom": 8}, key=key)
    return []


def zn_chart_toolbar(key):
    """Zoom in / out / reset for time-series charts."""
    zkey = f"{key}_zoom"
    if zkey not in st.session_state:
        st.session_state[zkey] = 1.0
    b1, b2, b3, cap = st.columns([0.9, 0.95, 0.95, 3.0])
    if b1.button("Zoom in", key=f"{key}_zi"):
        st.session_state[zkey] = min(st.session_state[zkey] * 1.5, 12.0)
    if b2.button("Zoom out", key=f"{key}_zo"):
        st.session_state[zkey] = max(st.session_state[zkey] / 1.5, 1.0)
    if b3.button("Reset view", key=f"{key}_zr"):
        st.session_state[zkey] = 1.0
    factor = st.session_state[zkey]
    cap.caption(
        f"Zoom {factor:.1f}× · scroll on the plot to zoom, drag to pan"
        if factor > 1
        else "Zoom 1.0× · use the buttons, or scroll on the plot"
    )
    return factor


def _time_domain(series, zoom):
    s = pd.to_datetime(series, errors="coerce").dropna()
    if s.empty or zoom <= 1:
        return None
    span = s.max() - s.min()
    if span == pd.Timedelta(0):
        return None
    end = s.max()
    start = end - span / zoom
    return [start, end]


def zn_area_chart(data, x_col, y_col, color_col=None, x_title="Leg start date", y_title="Issue occurrences", zoom_key=None):
    zoom = zn_chart_toolbar(zoom_key) if zoom_key else 1.0
    domain = _time_domain(data[x_col], zoom)
    x_kw = {
        "title": x_title,
        "axis": alt.Axis(format="%b %Y", grid=False, tickCount=8, labelAngle=0),
    }
    if domain:
        x_kw["scale"] = alt.Scale(domain=domain)
    encode_kwargs = {
        "x": alt.X(f"{x_col}:T", **x_kw),
        "y": alt.Y(
            f"{y_col}:Q",
            title=y_title,
            stack="zero" if color_col else False,
            axis=alt.Axis(format=",", grid=True, domain=False, tickCount=5),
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
            scale=alt.Scale(range=ZN_PALETTE),
        )
    chart = alt.Chart(data).mark_area(opacity=0.82, interpolate="monotone", line={"strokeWidth": 1.5}).encode(**encode_kwargs)
    try:
        chart = chart.interactive()
    except Exception:
        pass
    _zn_show(chart, 340, padding={"left": 8, "right": 16, "top": 12, "bottom": 12}, key=zoom_key)


def zn_line_chart(data, x_col, y_col, color_col, x_title, y_title, height=300, zoom_key=None):
    zoom = zn_chart_toolbar(zoom_key) if zoom_key else 1.0
    domain = _time_domain(data[x_col], zoom)
    x_kw = {
        "title": x_title,
        "axis": alt.Axis(format="%b %d", labelAngle=0),
    }
    if domain:
        x_kw["scale"] = alt.Scale(domain=domain)
    try:
        point_mark = alt.OverlayMarkDef(size=40)
    except Exception:
        point_mark = True
    chart = (
        alt.Chart(data)
        .mark_line(strokeWidth=2, point=point_mark)
        .encode(
            x=alt.X(f"{x_col}:T", **x_kw),
            y=alt.Y(f"{y_col}:Q", title=y_title, axis=alt.Axis(format=",", grid=True, domain=False)),
            color=alt.Color(f"{color_col}:N", title=None, scale=alt.Scale(range=ZN_PALETTE)),
            tooltip=[
                alt.Tooltip(x_col, type="temporal", title="Date"),
                alt.Tooltip(color_col),
                alt.Tooltip(y_col, title="Count", format=","),
            ],
        )
    )
    try:
        chart = chart.interactive()
    except Exception:
        pass
    _zn_show(chart, height, key=zoom_key)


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
        st.markdown(
            '<div class="zn-insight">This module runs the full DETAILS-masking / issue-split '
            "query against <code>enriched_dnv_errors</code>. It is cached for 30 minutes after "
            "the first load so Overview and Vessel Analysis stay fast.</div>",
            unsafe_allow_html=True,
        )
        if st.button("▶ Load DNV DQ Dashboard", type="primary", key="dq_load_btn"):
            st.session_state.dq_ready = True
            st.rerun()
        return

    dq_raw = load_dq_data()
    if st.button("🔄 Refresh DQ categories", key="dq_refresh"):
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

    st.markdown('<p class="zn-section-title">Drill down</p>', unsafe_allow_html=True)
    st.caption("Pick a value in the dropdowns. Charts, KPIs and the table all follow the same focus.")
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
    n_reports = int(dq_df["ROW_ID"].nunique())
    n_vessels = int(dq_df["VESSEL_NAME"].nunique())

    top_row = cat_agg.iloc[0]
    top_cat_text = str(top_row["CATEGORY"])
    top_cat_short = html.escape(top_cat_text[:180] + ("…" if len(top_cat_text) > 180 else ""))
    top_check_text = html.escape(str(top_row["CHECK_NAME"]))
    st.markdown(
        f'<div class="zn-insight">💡 The most common issue template is '
        f"<b>{top_cat_short}</b> "
        f"— {int(top_row['OCCURRENCES']):,} occurrences "
        f"({top_row['PCT_OF_ALL']:.1f}% of all issues in view), "
        f"under check <b>{top_check_text}</b>.</div>",
        unsafe_allow_html=True,
    )

    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Issue occurrences", f"{n_issues:,}")
    k2.metric("Distinct templates", f"{n_templates:,}")
    k3.metric("Checks involved", f"{n_checks:,}")
    k4.metric("Reports affected", f"{n_reports:,}")
    k5.metric("Vessels affected", f"{n_vessels:,}")

    st.markdown('<p class="zn-section-title">Issue mix</p>', unsafe_allow_html=True)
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
            color=ZN_TEAL,
            height=max(320, min(520, 26 * min(15, len(check_counts)) + 48)),
            key="dq_chart_checks",
            select_field="CHECK_NAME",
            highlight=None if drill_check == "All" else drill_check,
        )
        _apply_chart_pick("dq_drill_check", picked_check)

    st.markdown('<p class="zn-section-title">Breakdown</p>', unsafe_allow_html=True)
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
        render_ranked_bars(dq_df.groupby("DNV_STATUS").size().sort_values(ascending=False), top_n=8)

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
            color=ZN_TEAL,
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

    st.markdown('<p class="zn-section-title">Trend</p>', unsafe_allow_html=True)
    st.subheader("Issue volume over leg start time")
    st.caption("Daily issue count stacked by DNV status. Use Zoom in / Zoom out / Reset view, or scroll and drag on the plot.")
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
        zn_area_chart(trend, "LEG_DAY", "OCCURRENCES", color_col="DNV_STATUS", zoom_key="dq_trend")

    st.markdown('<p class="zn-section-title">Detail</p>', unsafe_allow_html=True)
    st.subheader("Check × template mix")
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
        "⬇️ Download categorised issues as CSV",
        data=mix.to_csv(index=False),
        file_name="dnv_dq_categories_filtered.csv",
        mime="text/csv",
        key="dq_download",
    )

    with st.expander("Issue-level rows (filtered)"):
        st.caption(f"{len(dq_df):,} issue rows after filters — one row per split issue inside a DNV error.")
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
        st.caption(
            f"Showing up to {MAX_GRID_ROWS:,} most recent; use the CSV download above for the aggregated view."
        )
        st.dataframe(
            dq_df[show_cols].sort_values("LEG_START_TIME", ascending=False, na_position="last").head(MAX_GRID_ROWS),
            use_container_width=True,
            hide_index=True,
        )


def render_base_categories_tab():
    st.subheader("Base categories")
    st.caption(
        "DQ issue templates mapped to higher-level category groups. "
        "Uses the same DQ data as the DNV DQ Dashboard but aggregated to "
        "curated categories instead of raw check/template combos."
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
    st.markdown(
        f'<div class="zn-insight">💡 <b>{top["CATEGORY_GROUP"]}</b> is the largest category group '
        f"({int(top['OCCURRENCES']):,} occurrences, {top['PCT']:.1f}%). "
        f"The top 3 groups account for {top3_pct:.0f}% of all issues.</div>",
        unsafe_allow_html=True,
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
            color=ZN_TEAL,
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
        f"counts as active on every day between its start and end time (capped at {MAX_LEG_SPAN_DAYS} days)."
    )
    issue_days = _explode_active_days(out.dropna(subset=["LEG_START_TIME"]))
    if issue_days.empty:
        st.info("No rows with a leg start time in the current filter.")
    else:
        trend = issue_days.groupby(["LEG_DAY", "CATEGORY_GROUP"]).size().reset_index(name="OCCURRENCES")
        legs_unique = out.dropna(subset=["LEG_START_TIME", "LEG_ID"]).drop_duplicates(subset=["LEG_ID"]) if "LEG_ID" in out.columns else out.dropna(subset=["LEG_START_TIME"]).drop_duplicates()
        if "LEG_ID" in out.columns and not legs_unique.empty:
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
                    zoom_key="bc_trend",
                )
        else:
            st.info("No LEG_ID on DQ rows — rate trend needs distinct legs in the denominator.")

    st.markdown("---")
    st.subheader("Category group detail table")
    st.dataframe(
        group_agg[["CATEGORY_GROUP", "OCCURRENCES", "PCT", "CUM_PCT", "DISTINCT_ERRORS", "VESSELS", "CUSTOMERS", "CHECKS"]],
        use_container_width=True,
        hide_index=True,
        column_config={
            "CATEGORY_GROUP": st.column_config.TextColumn("Category group", width="large"),
            "OCCURRENCES": st.column_config.ProgressColumn(
                "Occurrences",
                format="%d",
                min_value=0,
                max_value=int(group_agg["OCCURRENCES"].max()) if not group_agg.empty else 1,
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
        "⬇️ Download base categories as CSV",
        data=group_agg.to_csv(index=False),
        file_name="dnv_base_categories.csv",
        mime="text/csv",
        key="bc_download",
    )


# ---------------------------------------------------------------------------
# Load + sidebar filters
# ---------------------------------------------------------------------------

raw_df = load_data()

st.markdown(
    """
    <div class="zn-hero">
        <div class="zn-eyebrow">Emission · Customer Data Team · Tech Onboarding</div>
        <h1>⚓ DNV Error Dashboard</h1>
        <p>Track what's failing in DNV report ingestion, spot which vessels and categories dominate,
        and measure whether shipped fixes actually reduced error volume.</p>
    </div>
    """,
    unsafe_allow_html=True,
)

with st.sidebar:
    st.header("🔍 Filters")
    if st.button("🔄 Refresh data", use_container_width=True):
        load_data.clear()
        load_emissions_connect_data.clear()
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

# Week-over-week comparison, always computed off the full dataset (ignoring the
# date-range filter, but respecting vessel/category filters) so it's a stable
# "how are we trending right now" signal regardless of what window is selected.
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

tab_overview, tab_vessels, tab_details, tab_dq, tab_base_cat = st.tabs(
    ["📊 Overview", "🚢 Vessel Analysis", "🔎 Error Details", "🧪 DNV DQ Dashboard", "📁 Base Categories"]
)

# ---------------------------------------------------------------------------
# Overview — category breakdown + trend over time
# ---------------------------------------------------------------------------

with tab_overview:
    m1, m2, m3, m4, m5 = st.columns(5)
    m1.metric("Errors (filtered view)", f"{len(df):,}")
    m2.metric("Categories", df[CATEGORY_COL].nunique())
    m3.metric("Vessels affected", df["VESSEL_NAME"].nunique())
    m4.metric("Severity levels", df["SEVERITY"].nunique() if "SEVERITY" in df.columns else 0)
    m5.metric(
        "Last 7 days vs prior 7",
        f"{this_week_count:,}",
        delta=f"{week_delta:+,} ({week_pct:+.0f}%)" if week_pct is not None else f"{week_delta:+,}",
        delta_color="inverse",
    )
    tab_df = render_local_filters(df, "overview")
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        cat_opts = sorted(tab_df[CATEGORY_COL].dropna().unique().tolist())
        sev_opts = sorted(tab_df["SEVERITY"].dropna().unique().tolist()) if "SEVERITY" in tab_df.columns else []
        st.markdown('<p class="zn-section-title">Drill down</p>', unsafe_allow_html=True)
        st.caption("Select a category or severity. The trend charts follow the same focus.")
        oc1, oc2, oc3 = st.columns([1.4, 1.2, 0.6])
        ov_cat = oc1.selectbox("Category", ["All"] + cat_opts, key="ov_drill_cat")
        ov_sev = oc2.selectbox("Severity", ["All"] + sev_opts, key="ov_drill_sev") if sev_opts else "All"
        oc3.button(
            "Reset",
            key="ov_drill_reset",
            on_click=_reset_selects,
            args=("ov_drill_cat", "ov_drill_sev"),
        )
        if ov_cat != "All":
            tab_df = tab_df[tab_df[CATEGORY_COL] == ov_cat]
        if ov_sev != "All" and "SEVERITY" in tab_df.columns:
            tab_df = tab_df[tab_df["SEVERITY"] == ov_sev]
        if tab_df.empty:
            st.info("No errors match this drill-down. Reset to see the full view.")
        else:
            cat_counts_series = tab_df.groupby(CATEGORY_COL).size().sort_values(ascending=False)
            top_cat = cat_counts_series.index[0]
            top_cat_share = cat_counts_series.iloc[0] / cat_counts_series.sum() * 100
            top3_share = cat_counts_series.head(3).sum() / cat_counts_series.sum() * 100
            st.markdown(
                f'<div class="zn-insight">💡 <b>{top_cat}</b> is the single largest category '
                f"({top_cat_share:.0f}% of all errors in view). The top 3 categories together make up "
                f"{top3_share:.0f}% of total volume.</div>",
                unsafe_allow_html=True,
            )

            col1, col2 = st.columns([1, 1])

            with col1:
                st.subheader("Errors by category")
                st.caption("Use the category filter above to drill in. Hover a bar for exact counts.")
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
                st.caption("Hover for daily counts. Use Zoom in / Zoom out / Reset view, or scroll and drag on the plot.")
                trend = tab_df.groupby(DATE_COL).size().reset_index(name="count").sort_values(DATE_COL)
                trend[DATE_COL] = pd.to_datetime(trend[DATE_COL])
                zn_area_chart(
                    trend,
                    DATE_COL,
                    "count",
                    x_title="Ingestion date",
                    y_title="Errors",
                    zoom_key="ov_area",
                )

                st.subheader("Trend by top categories")
                st.caption("Same trend, split out for the 5 largest categories. Use the zoom buttons, or scroll and drag.")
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
                        zoom_key="ov_line",
                    )

            if "SEVERITY" in tab_df.columns:
                st.subheader("Severity distribution")
                st.caption("Use the severity filter above to drill in. Hover a bar for exact counts.")
                sev_df = tab_df.groupby("SEVERITY").size().sort_values(ascending=False).rename("count").reset_index()
                picked_sev = zn_bar_chart(
                    sev_df,
                    x_col="count",
                    y_col="SEVERITY",
                    x_title="Errors",
                    y_title=None,
                    color=ZN_TEAL,
                    height=max(220, 28 * len(sev_df) + 40),
                    key="ov_chart_severity",
                    select_field="SEVERITY",
                    highlight=None if ov_sev == "All" else ov_sev,
                )
                _apply_chart_pick("ov_drill_sev", picked_sev)


# ---------------------------------------------------------------------------
# Vessel Analysis — vessel breakdown + vessel x category
# ---------------------------------------------------------------------------

with tab_vessels:
    tab_df = render_local_filters(df, "vessels")
    tab_base = tab_df
    tab_df = apply_cmbtech_modules(tab_df, "vessels")
    n_reports_local = int(tab_df["REPORT_ID"].nunique()) if "REPORT_ID" in tab_df.columns and not tab_df.empty else 0
    lc1, lc2, lc3 = st.columns(3)
    lc1.metric("Reports in view", f"{n_reports_local:,}")
    lc2.metric("Vessels in view", int(tab_df["VESSEL_NAME"].nunique()) if not tab_df.empty else 0)
    lc3.metric("Categories in view", int(tab_df[CATEGORY_COL].nunique()) if not tab_df.empty else 0)
    if is_cmbtech_compliance_enabled("vessels"):
        st.caption(
            "These counts follow Customer / IMO / Vessel plus the Regulatory compliance or "
            "Emissions Connect segment and year, on top of the sidebar filters."
        )
    else:
        st.caption(
            "These counts follow the Customer / IMO / Vessel refine filters above, "
            "on top of the sidebar date / vessel / category filters."
        )
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        if is_cmbtech_compliance_enabled("vessels"):
            render_error_reduction_trend(
                cmbtech_trend_scope(tab_base, "vessels"),
                "ves_wow",
                slice_label=cmbtech_slice_label("vessels"),
            )
        vessel_counts_series = tab_df.groupby("VESSEL_NAME").size().sort_values(ascending=False)
        top_vessel = vessel_counts_series.index[0]
        top_vessel_share = vessel_counts_series.iloc[0] / vessel_counts_series.sum() * 100
        st.markdown(
            f'<div class="zn-insight">💡 <b>{top_vessel}</b> has the most errors in view '
            f"({vessel_counts_series.iloc[0]:,}, {top_vessel_share:.0f}% of the filtered total).</div>",
            unsafe_allow_html=True,
        )

        st.markdown('<p class="zn-section-title">Drill down</p>', unsafe_allow_html=True)
        st.caption("Select a vessel. The vessel × category table follows the same focus.")
        vessel_opts = vessel_counts_series.index.tolist()
        vc1, vc2 = st.columns([3, 0.7])
        ves_focus = vc1.selectbox("Vessel", ["All"] + vessel_opts[:80], key="ves_drill_vessel")
        vc2.button(
            "Reset",
            key="ves_drill_reset",
            on_click=_reset_selects,
            args=("ves_drill_vessel",),
        )
        if ves_focus != "All":
            focused_n = int(vessel_counts_series.get(ves_focus, 0))
            st.caption(f"{focused_n:,} error(s) for **{ves_focus}** after local filters.")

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

        st.subheader("Reports per category")
        st.caption(
            "Distinct REPORT_ID count by check group. Follows the local filters "
            "and the vessel drill-down above."
        )
        cat_scope = tab_df if ves_focus == "All" else tab_df[tab_df["VESSEL_NAME"] == ves_focus]
        if "REPORT_ID" in cat_scope.columns:
            reports_by_cat = (
                cat_scope.groupby(CATEGORY_COL)
                .agg(REPORTS=("REPORT_ID", "nunique"), ERRORS=("ERROR_ID", "count"))
                .reset_index()
                .sort_values("REPORTS", ascending=False)
            )
        else:
            reports_by_cat = (
                cat_scope.groupby(CATEGORY_COL)
                .size()
                .reset_index(name="REPORTS")
                .sort_values("REPORTS", ascending=False)
            )
            reports_by_cat["ERRORS"] = reports_by_cat["REPORTS"]
        if reports_by_cat.empty:
            st.info("No reports match the current filters.")
        else:
            rp1, rp2 = st.columns([1.2, 1])
            with rp1:
                zn_bar_chart(
                    reports_by_cat[[CATEGORY_COL, "REPORTS"]].rename(columns={"REPORTS": "count"}),
                    x_col="count",
                    y_col=CATEGORY_COL,
                    x_title="Reports",
                    y_title=None,
                    height=max(240, 22 * min(12, len(reports_by_cat)) + 40),
                    key="ves_chart_reports_category",
                )
            with rp2:
                st.dataframe(
                    reports_by_cat,
                    use_container_width=True,
                    hide_index=True,
                    column_config={
                        "REPORTS": st.column_config.NumberColumn("Reports"),
                        "ERRORS": st.column_config.NumberColumn("Errors"),
                    },
                )

        st.subheader("Vessel × Category breakdown")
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
# Error Details — drill-down to raw error reason/message
# ---------------------------------------------------------------------------

with tab_details:
    tab_base = render_local_filters(df, "details")
    tab_df = apply_cmbtech_modules(tab_base, "details")
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        trend_src = (
            cmbtech_trend_scope(tab_base, "details")
            if is_cmbtech_compliance_enabled("details")
            else tab_base
        )
        render_error_reduction_trend(
            trend_src,
            "det_wow",
            slice_label=cmbtech_slice_label("details") if is_cmbtech_compliance_enabled("details") else None,
        )

        st.subheader("Drill down to individual errors")
        st.caption(
            "Error reason / recommendation follows Customer / IMO / Vessel and the "
            "Regulatory Compliance or Emissions Connect selection above."
        )

        d1, d2, d3 = st.columns([1, 1, 1.4])
        cat_col = CATEGORY_COL if CATEGORY_COL in tab_df.columns else "ORIGINAL_CHECK_GROUP"
        cat_choices = ["All"]
        if cat_col in tab_df.columns:
            cat_choices += sorted(tab_df[cat_col].dropna().astype(str).unique().tolist())
        if st.session_state.get("detail_category") not in cat_choices:
            st.session_state.detail_category = "All"
        drill_category = d1.selectbox("Category", options=cat_choices, key="detail_category")
        detail_scope = tab_df if drill_category == "All" or cat_col not in tab_df.columns else tab_df[tab_df[cat_col].astype(str) == drill_category]

        check_opts = (
            sorted(detail_scope["CHECK_NAME"].dropna().unique().tolist())
            if "CHECK_NAME" in detail_scope.columns
            else []
        )
        drill_check = d2.selectbox("Check name", options=["All"] + check_opts, key="detail_check_name")
        if drill_check != "All" and "CHECK_NAME" in detail_scope.columns:
            detail_scope = detail_scope[detail_scope["CHECK_NAME"] == drill_check]

        text_search = d3.text_input("Search in error details/recommendation", key="detail_text_search")
        if text_search:
            rec = detail_scope["RECOMMENDATION"] if "RECOMMENDATION" in detail_scope.columns else ""
            det = detail_scope["DETAILS"] if "DETAILS" in detail_scope.columns else ""
            mask = det.astype(str).str.contains(text_search, case=False, na=False)
            if "RECOMMENDATION" in detail_scope.columns:
                mask = mask | rec.astype(str).str.contains(text_search, case=False, na=False)
            detail_scope = detail_scope[mask]

        sort_col = DATE_COL if DATE_COL in detail_scope.columns else "ERROR_ID"
        if sort_col in detail_scope.columns:
            detail_scope = detail_scope.sort_values(sort_col, ascending=False)

        n_detail = len(detail_scope)
        if n_detail > MAX_GRID_ROWS:
            st.caption(
                f"{n_detail:,} matching error(s). Showing the {MAX_GRID_ROWS:,} most recent in the grid — "
                "narrow the filters, or download a CSV below for the full set."
            )
        else:
            st.caption(f"{n_detail:,} error(s) after the current filter selection.")
        st.dataframe(
            detail_scope.head(MAX_GRID_ROWS),
            use_container_width=True,
            hide_index=True,
            column_config={
                "DETAILS": st.column_config.TextColumn("DETAILS", width="large"),
                "RECOMMENDATION": st.column_config.TextColumn("RECOMMENDATION", width="large"),
            },
        )

        st.markdown(f"**Full error reason / recommendation** (first {MAX_DETAIL_EXPANDERS} shown)")
        for _, row in detail_scope.head(MAX_DETAIL_EXPANDERS).iterrows():
            regime = row["REGIME"] if "REGIME" in row.index and pd.notna(row.get("REGIME")) else None
            group = row[cat_col] if cat_col in row.index else ""
            label_bits = [
                str(row.get("ERROR_ID", "")),
                str(row.get("VESSEL_NAME", "")),
            ]
            if regime:
                label_bits.append(str(regime))
            label_bits.append(f"{group} / {row.get('CHECK_NAME', '')}")
            with st.expander(" — ".join(label_bits)):
                st.write(f"**Severity:** {row.get('SEVERITY', 'n/a')}")
                st.write(f"**DNV status:** {row.get('DNV_STATUS', 'n/a')}")
                if regime:
                    st.write(f"**Regime:** {regime}")
                st.write(f"**Ingestion Time:** {row.get(DATE_COL, 'n/a')}")
                st.write("**Details:**")
                st.code(row.get("DETAILS") or "—", language=None)
                st.write("**Recommendation:**")
                st.code(row.get("RECOMMENDATION") or "—", language=None)

        dl1, dl2 = st.columns(2)
        with dl1:
            st.download_button(
                "⬇️ Download filtered errors as CSV",
                data=detail_scope.to_csv(index=False),
                file_name="dnv_errors_filtered.csv",
                mime="text/csv",
                key="details_full_csv",
                help="All columns from the current Error Details filter.",
            )
        with dl2:
            tracker_df = build_tracker_export(detail_scope, "details")
            st.download_button(
                "⬇️ Download tracker CSV (sample.tsv layout)",
                data=tracker_df.to_csv(index=False),
                file_name="dnv_error_tracker.csv",
                mime="text/csv",
                key="details_tracker_csv",
                help=(
                    "Client, Vessel, IMO, Error Type, Regulatory, Leg Start, Leg End, "
                    "and Error Description are filled from the current filters. "
                    "Other tracker columns are left blank."
                ),
            )


# ---------------------------------------------------------------------------
# DNV DQ Dashboard — categorised issue templates from dnv_dq_categorise_query.sql
# ---------------------------------------------------------------------------

with tab_dq:
    render_dq_tab()


with tab_base_cat:
    render_base_categories_tab()












