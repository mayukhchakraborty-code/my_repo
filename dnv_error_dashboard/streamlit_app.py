"""
DNV Error Dashboard — Snowsight Streamlit App

Ticket: CDT-4517 (https://linear.app/zeronorth/issue/CDT-4517)
Internal dashboard (Emission Analytics team + adjacent stakeholders) built on
top of prod_customer_data.dnv_integration.enriched_dnv_errors — the same
table/query used by dnv_error_dashboard/app.py (the existing Flask + browser
dashboard). This is a separate, Snowsight-native Streamlit app: it runs
inside Snowsight and uses get_active_session() instead of app.py's
interactive Snowflake login flow.

Category = CHECK_GROUP (broader grouping of DNV checks). CHECK_NAME is
surfaced as a secondary breakdown within the detail/drill-down view.

Theme: ZeroNorth deep teal/navy + green gradient (see veslink_outbound/Design.pdf).
"""

from datetime import date, timedelta
from functools import partial

import pandas as pd
import streamlit as st
from snowflake.snowpark.context import get_active_session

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

tab_overview, tab_vessels, tab_details = st.tabs(
    ["📊 Overview", "🚢 Vessel Analysis", "🔎 Error Details"]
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

