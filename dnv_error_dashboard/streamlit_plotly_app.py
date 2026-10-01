"""
DNV Error Dashboard 


Internal dashboard (Emission Analytics team + adjacent stakeholders) built on
top of prod_customer_data.dnv_integration.enriched_dnv_errors — the same
table/query used by dnv_error_dashboard/app.py (the existing Flask + browser
dashboard). This is a separate, Snowsight-native Streamlit app: it runs
inside Snowsight and uses get_active_session() instead of app.py's
interactive Snowflake login flow.

Snowsight edition: same modules and ZeroNorth theme. Charts use built-in Streamlit
(Vega) only — no Plotly — so the app does not need PyPI / External Access.

Adds a DNV DQ Dashboard module that runs the DETAILS-masking / issue-split
categorisation query (dnv_dq_categorise_query.sql) and visualises the resulting
issue templates with filters on DNV_STATUS, IMO, VESSEL_NAME, CUSTOMER,
LEG_START_TIME and LEG_END_TIME.

Category = CHECK_GROUP (broader grouping of DNV checks). CHECK_NAME is
surfaced as a secondary breakdown within the detail/drill-down view.

Theme: ZeroNorth deep teal/navy + green gradient (see veslink_outbound/Design.pdf).
"""

import html
from datetime import date, timedelta
from functools import partial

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

        .stTabs [data-baseweb="tab-list"] {
            gap: 0.35rem; background: var(--zn-card-alt); border-radius: 0.75rem;
            padding: 0.35rem; border: 1px solid rgba(18, 88, 107, 0.12);
        }
        .stTabs [data-baseweb="tab-highlight"], .stTabs [data-baseweb="tab-border"] { display: none; }
        .stTabs [data-baseweb="tab"] {
            font-weight: 700; font-size: 0.95rem; color: #5b7178;
            border-radius: 0.5rem; padding: 0.5rem 1.1rem; background: transparent;
            transition: background 0.15s ease, color 0.15s ease;
        }
        .stTabs [data-baseweb="tab"]:hover { color: var(--zn-teal); background: rgba(18, 88, 107, 0.08); }
        .stTabs [aria-selected="true"] {
            background: linear-gradient(120deg, var(--zn-teal) 0%, var(--zn-green) 100%) !important;
            color: #ffffff !important; box-shadow: 0 2px 8px rgba(10, 37, 48, 0.18);
        }
        .stTabs [aria-selected="true"]:hover { color: #ffffff; }
        .stTabs [data-baseweb="tab-panel"] { padding-top: 1.25rem; }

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
    </style>
    """,
    unsafe_allow_html=True,
)

session = get_active_session()

CATEGORY_COL = "CHECK_GROUP"
DATE_COL = "INGESTION_TIME"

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
        LEG_START_DATETIME AS LEG_START_TIME,
        LEG_END_DATETIME   AS LEG_END_TIME
    FROM prod_customer_data.dnv_integration.enriched_dnv_errors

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


def zn_bar_chart(data, x_col, y_col, x_title, y_title, color=ZN_GREEN, height=360, sort="-x"):
    """Ranking via Streamlit's built-in bar chart (no extra packages)."""
    plot = data.copy()
    if sort == "-x":
        plot = plot.sort_values(x_col, ascending=False)
    st.bar_chart(plot.set_index(y_col)[x_col])


def zn_donut_chart(data, cat_col, val_col, title):
    """Status mix as a built-in bar chart (pie/donut would require Plotly)."""
    plot = data.sort_values(val_col, ascending=False)
    st.bar_chart(plot.set_index(cat_col)[val_col])


def zn_area_chart(data, x_col, y_col, color_col=None):
    plot = data.copy()
    if color_col:
        wide = plot.pivot_table(index=x_col, columns=color_col, values=y_col, aggfunc="sum").fillna(0)
        st.area_chart(wide)
    else:
        st.area_chart(plot.set_index(x_col)[y_col])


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

    dq_df = apply_dq_filters(
        dq_raw, sel_status, sel_imo, sel_vessel, sel_customer, sel_leg_start, sel_leg_end
    )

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
        st.caption("Normalised DETAILS sentences. Hover a bar for the full template, check and share.")
        top_n_cat = st.slider("Show top N templates", 5, 40, 15, key="dq_top_n_cat")
        top_cat = cat_agg.head(top_n_cat).copy()
        top_cat["TEMPLATE"] = top_cat["CATEGORY"].astype(str).str.slice(0, 48)
        top_cat.loc[top_cat["CATEGORY"].astype(str).str.len() > 48, "TEMPLATE"] += "…"
        dup_tpl = top_cat["TEMPLATE"].duplicated(keep=False)
        top_cat.loc[dup_tpl, "TEMPLATE"] = (
            top_cat.loc[dup_tpl, "TEMPLATE"] + " · " + top_cat.loc[dup_tpl, "CHECK_NUMBER"].astype(str)
        )
        chart_cat = top_cat[["TEMPLATE", "OCCURRENCES", "PCT_OF_ALL", "CHECK_NAME", "CATEGORY", "REPORTS_AFFECTED"]]
        zn_bar_chart(
            chart_cat,
            x_col="OCCURRENCES",
            y_col="TEMPLATE",
            x_title="Occurrences",
            y_title=None,
            height=max(320, min(520, 26 * len(chart_cat) + 48)),
        )

    with right:
        st.subheader("Occurrences by check")
        st.caption("Which DNV checks generate the most distinct issues.")
        check_counts = (
            cat_agg.groupby(["CHECK_NUMBER", "CHECK_NAME"], as_index=False)
            .agg(OCCURRENCES=("OCCURRENCES", "sum"), TEMPLATES=("CATEGORY", "nunique"))
            .sort_values("OCCURRENCES", ascending=False)
        )
        check_counts["CHECK_LABEL"] = (
            check_counts["CHECK_NUMBER"].astype(str) + " · " + check_counts["CHECK_NAME"].astype(str).str.slice(0, 36)
        )
        zn_bar_chart(
            check_counts.head(15)[["CHECK_LABEL", "OCCURRENCES", "TEMPLATES", "CHECK_NAME"]],
            x_col="OCCURRENCES",
            y_col="CHECK_LABEL",
            x_title="Occurrences",
            y_title=None,
            color=ZN_TEAL,
            height=max(320, min(520, 26 * min(15, len(check_counts)) + 48)),
        )

    st.markdown('<p class="zn-section-title">Breakdown</p>', unsafe_allow_html=True)
    d1, d2, d3 = st.columns(3)

    with d1:
        st.subheader("By DNV status")
        st.caption("Share of issue occurrences by current DNV status.")
        status_counts = (
            dq_df.groupby("DNV_STATUS").size().reset_index(name="OCCURRENCES").sort_values("OCCURRENCES", ascending=False)
        )
        zn_donut_chart(status_counts, "DNV_STATUS", "OCCURRENCES", "DNV status")
        render_ranked_bars(dq_df.groupby("DNV_STATUS").size().sort_values(ascending=False), top_n=8)

    with d2:
        st.subheader("By customer")
        st.caption("Issue volume across the largest customers in view.")
        cust_counts = (
            dq_df.groupby("CUSTOMER").size().reset_index(name="OCCURRENCES").sort_values("OCCURRENCES", ascending=False)
        )
        cust_top = cust_counts.head(12)
        zn_bar_chart(
            cust_top,
            x_col="OCCURRENCES",
            y_col="CUSTOMER",
            x_title="Occurrences",
            y_title=None,
            color=ZN_TEAL,
            height=320,
        )

    with d3:
        st.subheader("By vessel")
        st.caption("Issue volume across the largest vessels in view.")
        ves_counts = (
            dq_df.groupby("VESSEL_NAME").size().reset_index(name="OCCURRENCES").sort_values("OCCURRENCES", ascending=False)
        )
        ves_top_n = st.slider("Top N vessels", 5, 30, 12, key="dq_top_n_ves")
        ves_top = ves_counts.head(ves_top_n)
        zn_bar_chart(
            ves_top,
            x_col="OCCURRENCES",
            y_col="VESSEL_NAME",
            x_title="Occurrences",
            y_title=None,
            height=320,
        )

    st.markdown('<p class="zn-section-title">Trend</p>', unsafe_allow_html=True)
    st.subheader("Issue volume over leg start time")
    st.caption("Daily issue count stacked by DNV status. Hover a day for the exact split.")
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
        zn_area_chart(trend, "LEG_DAY", "OCCURRENCES", color_col="DNV_STATUS")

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
        st.dataframe(
            dq_df[show_cols].sort_values("LEG_START_TIME", ascending=False, na_position="last"),
            use_container_width=True,
            hide_index=True,
        )


# ---------------------------------------------------------------------------
# Load + sidebar filters
# ---------------------------------------------------------------------------

raw_df = load_data()

st.markdown(
    """
    <div class="zn-hero">
        <div class="zn-eyebrow">Emission Analytics · Customer Data Team</div>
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

tab_overview, tab_vessels, tab_details, tab_dq = st.tabs(
    ["📊 Overview", "🚢 Vessel Analysis", "🔎 Error Details", "🧪 DNV DQ Dashboard"]
)

# ---------------------------------------------------------------------------
# Overview — category breakdown + trend over time
# ---------------------------------------------------------------------------

with tab_overview:
    tab_df = render_local_filters(df, "overview")
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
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
            st.caption("Ranked by volume — longer bar = more errors in that category.")
            render_ranked_bars(cat_counts_series, top_n=10)
            with st.expander("View full category table"):
                st.dataframe(
                    cat_counts_series.rename("count").reset_index(),
                    use_container_width=True,
                    hide_index=True,
                )

        with col2:
            st.subheader("Error volume over time")
            st.caption("Daily error count across the selected date range.")
            trend = tab_df.groupby(DATE_COL).size().reset_index(name="count").sort_values(DATE_COL)
            st.area_chart(trend.set_index(DATE_COL)["count"])

            st.subheader("Trend by top categories")
            st.caption("Same trend, split out for the 5 largest categories so you can see which ones are moving.")
            top5 = cat_counts_series.head(5).index
            trend_cat = (
                tab_df[tab_df[CATEGORY_COL].isin(top5)]
                .groupby([DATE_COL, CATEGORY_COL])
                .size()
                .reset_index(name="count")
            )
            trend_cat_wide = trend_cat.pivot(index=DATE_COL, columns=CATEGORY_COL, values="count").fillna(0)
            st.line_chart(trend_cat_wide)

        if "SEVERITY" in tab_df.columns:
            st.subheader("Severity distribution")
            st.caption("Share of errors at each severity level, in the current filtered view.")
            sev_counts = tab_df.groupby("SEVERITY").size().sort_values(ascending=False)
            render_ranked_bars(sev_counts, top_n=len(sev_counts))


# ---------------------------------------------------------------------------
# Vessel Analysis — vessel breakdown + vessel x category
# ---------------------------------------------------------------------------

with tab_vessels:
    tab_df = render_local_filters(df, "vessels")
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        vessel_counts_series = tab_df.groupby("VESSEL_NAME").size().sort_values(ascending=False)
        top_vessel = vessel_counts_series.index[0]
        top_vessel_share = vessel_counts_series.iloc[0] / vessel_counts_series.sum() * 100
        st.markdown(
            f'<div class="zn-insight">💡 <b>{top_vessel}</b> has the most errors in view '
            f"({vessel_counts_series.iloc[0]:,}, {top_vessel_share:.0f}% of the filtered total).</div>",
            unsafe_allow_html=True,
        )

        st.subheader("Errors by vessel")
        top_n = st.slider("Show top N vessels", min_value=5, max_value=50, value=15, key="vessel_top_n")
        st.bar_chart(vessel_counts_series.head(top_n))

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
    tab_df = render_local_filters(df, "details")
    st.divider()
    if tab_df.empty:
        st.info("No errors match the current filters.")
    else:
        st.subheader("Drill down to individual errors")
        d1, d2, d3 = st.columns([1, 1, 1.4])
        drill_category = d1.selectbox(
            "Category", options=["All"] + sorted(tab_df[CATEGORY_COL].unique().tolist()), key="detail_category"
        )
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

        st.caption(f"{len(detail_scope):,} matching error(s).")
        summary_cols = [
            "ERROR_ID", "VESSEL_NAME", CATEGORY_COL, "CHECK_NAME", "SEVERITY",
            DATE_COL, "DNV_STATUS", "VOYAGE_NR",
        ]
        summary_cols = [c for c in summary_cols if c in detail_scope.columns]
        st.dataframe(
            detail_scope[summary_cols].sort_values(DATE_COL, ascending=False),
            use_container_width=True,
            hide_index=True,
        )

        st.markdown("**Full error reason / recommendation** (first 100 shown)")
        for _, row in detail_scope.head(100).iterrows():
            label = f"{row['ERROR_ID']} — {row['VESSEL_NAME']} — {row[CATEGORY_COL]} / {row.get('CHECK_NAME', '')}"
            with st.expander(label):
                st.write(f"**Severity:** {row.get('SEVERITY', 'n/a')}")
                st.write(f"**Ingestion Time:** {row.get(DATE_COL, 'n/a')}")
                st.write("**Details:**")
                st.code(row.get("DETAILS") or "—", language=None)
                st.write("**Recommendation:**")
                st.code(row.get("RECOMMENDATION") or "—", language=None)

        st.download_button(
            "⬇️ Download filtered errors as CSV",
            data=detail_scope.to_csv(index=False),
            file_name="dnv_errors_filtered.csv",
            mime="text/csv",
        )


# ---------------------------------------------------------------------------
# DNV DQ Dashboard — categorised issue templates from dnv_dq_categorise_query.sql
# ---------------------------------------------------------------------------

with tab_dq:
    render_dq_tab()
