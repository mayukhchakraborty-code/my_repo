"""
DNV Error Dashboard — Snowflake Snowsight Streamlit
Replicates the Flask dashboard: same KPIs, same charts, same error-fixing table.
Run directly in Snowsight — no login needed (Snowsight handles auth).
Uses only altair (bundled with Streamlit — no extra packages required).
"""

import streamlit as st
import pandas as pd
import altair as alt
from snowflake.snowpark.context import get_active_session

# ── Page config ───────────────────────────────────────────────────────────────
st.set_page_config(
    page_title="DNV Error Dashboard — ZeroNorth",
    layout="wide",
    initial_sidebar_state="collapsed",
)

# ── CSS — matches Flask dark theme exactly ────────────────────────────────────
st.markdown("""
<style>
  /* ── Base ── */
  .stApp, .stApp > div, section[data-testid="stSidebar"] { background-color: #0d1117 !important; }
  .main .block-container { padding-top: 1rem; padding-bottom: 2rem; max-width: 100%; }
  body, p, span, label, div { color: #e2e8f0; font-family: 'Segoe UI', system-ui, sans-serif; }
  h1, h2, h3, h4 { color: #e2e8f0 !important; font-family: 'Segoe UI', system-ui, sans-serif; }

  /* ── Dashboard header ── */
  .dash-header {
    background: #161b22; border: 1px solid #2d3748; border-radius: 10px;
    padding: 14px 24px; display: flex; align-items: center;
    justify-content: space-between; margin-bottom: 18px;
  }
  .dash-header-left { display: flex; align-items: center; gap: 14px; }
  .logo {
    width: 36px; height: 36px;
    background: linear-gradient(135deg, #0077b6, #00b4d8);
    border-radius: 8px; display: inline-flex; align-items: center;
    justify-content: center; font-weight: 900; font-size: 16px; color: #fff; flex-shrink: 0;
  }
  .dash-title    { font-size: 18px; font-weight: 700; color: #e2e8f0; margin: 0; }
  .dash-subtitle { font-size: 12px; color: #8b9ab3; font-family: monospace; }
  .dash-meta     { display: flex; align-items: center; gap: 12px; }
  .meta-badge {
    background: #1e2530; border: 1px solid #2d3748; border-radius: 6px;
    padding: 5px 12px; font-size: 12px; color: #8b9ab3;
  }
  .meta-badge b { color: #00b4d8; }
  .live-dot { width: 7px; height: 7px; background: #22c55e; border-radius: 50%; display: inline-block; margin-right: 6px; }

  /* ── KPI cards ── */
  .kpi-card {
    background: #161b22; border: 1px solid #2d3748; border-radius: 10px;
    padding: 18px 20px; position: relative; overflow: hidden; height: 100%;
  }
  .kpi-card::before { content: ''; position: absolute; top: 0; left: 0; right: 0; height: 3px; }
  .kpi-blue::before   { background: #00b4d8; }
  .kpi-red::before    { background: #ef4444; }
  .kpi-green::before  { background: #22c55e; }
  .kpi-purple::before { background: #a78bfa; }
  .kpi-teal::before   { background: #2dd4bf; }
  .kpi-label { font-size: 11px; font-weight: 600; text-transform: uppercase; letter-spacing: .8px; color: #8b9ab3; margin-bottom: 8px; }
  .kpi-value { font-size: 32px; font-weight: 800; line-height: 1; }
  .kpi-blue   .kpi-value { color: #00b4d8; }
  .kpi-red    .kpi-value { color: #ef4444; }
  .kpi-green  .kpi-value { color: #22c55e; }
  .kpi-purple .kpi-value { color: #a78bfa; }
  .kpi-teal   .kpi-value { color: #2dd4bf; }
  .kpi-sub { font-size: 11px; color: #8b9ab3; margin-top: 6px; }

  /* ── Chart cards ── */
  .chart-card {
    background: #161b22; border: 1px solid #2d3748; border-radius: 10px;
    padding: 18px 20px; margin-bottom: 16px;
  }
  .chart-title { font-size: 13px; font-weight: 600; color: #e2e8f0; margin-bottom: 2px; }
  .chart-sub   { font-size: 11px; color: #8b9ab3; margin-bottom: 4px; }

  /* ── Tabs ── */
  .stTabs [data-baseweb="tab-list"] { background: #161b22 !important; border-bottom: 1px solid #2d3748 !important; gap: 0; }
  .stTabs [data-baseweb="tab"] {
    background: transparent !important; color: #8b9ab3 !important;
    font-size: 13px !important; font-weight: 500 !important;
    padding: 12px 20px !important; border-bottom: 2px solid transparent !important;
  }
  .stTabs [aria-selected="true"] { color: #00b4d8 !important; border-bottom: 2px solid #00b4d8 !important; background: transparent !important; }

  /* ── Filters ── */
  .search-header { font-size: 14px; font-weight: 600; color: #e2e8f0; margin-bottom: 14px; margin-top: 4px; }
  div[data-testid="stSelectbox"] > label,
  div[data-testid="stTextInput"] > label {
    font-size: 11px !important; font-weight: 600 !important;
    text-transform: uppercase !important; letter-spacing: .7px !important; color: #8b9ab3 !important;
  }
  div[data-testid="stSelectbox"] > div > div,
  div[data-testid="stTextInput"] > div > div > input {
    background: #1e2530 !important; border: 1px solid #2d3748 !important;
    color: #e2e8f0 !important; border-radius: 6px !important;
  }

  /* ── Selectbox dropdown popup (portal — rendered outside normal DOM) ── */
  [data-baseweb="popover"],
  [data-baseweb="popover"] > div,
  [data-baseweb="menu"],
  div[data-testid="stSelectboxVirtualDropdown"],
  ul[data-testid="stSelectboxVirtualDropdown"] {
    background-color: #1e2530 !important;
    border: 1px solid #2d3748 !important;
    border-radius: 6px !important;
    box-shadow: 0 8px 24px rgba(0,0,0,.5) !important;
  }
  [data-baseweb="option"],
  [data-testid="stSelectboxVirtualDropdown"] li {
    background-color: #1e2530 !important;
    color: #e2e8f0 !important;
    font-size: 13px !important;
    font-family: 'Segoe UI', system-ui, sans-serif !important;
  }
  [data-baseweb="option"]:hover,
  [data-testid="stSelectboxVirtualDropdown"] li:hover {
    background-color: #2d3748 !important;
    color: #00b4d8 !important;
    cursor: pointer !important;
  }
  [data-baseweb="option"][aria-selected="true"],
  [role="option"][aria-selected="true"] {
    background-color: rgba(0,180,216,0.12) !important;
    color: #00b4d8 !important;
    font-weight: 600 !important;
  }
  /* Selected value text inside the closed selectbox */
  [data-baseweb="select"] [data-testid="stMarkdownContainer"],
  [data-baseweb="select"] span,
  [data-baseweb="select"] div[value] {
    color: #e2e8f0 !important;
  }

  /* ── Table column headers (rendered as markdown, not buttons) ── */
  .th-cell {
    font-size: 11px; font-weight: 600; text-transform: uppercase;
    letter-spacing: .7px; color: #8b9ab3;
    background: #1e2530; padding: 10px 8px;
    border-bottom: 2px solid #2d3748;
    white-space: nowrap; overflow: hidden; text-overflow: ellipsis;
  }
  .th-cell.active { color: #00b4d8; border-bottom-color: #00b4d8; }

  /* ── Sort control row ── */
  .sort-label {
    font-size: 11px; font-weight: 600; text-transform: uppercase;
    letter-spacing: .7px; color: #8b9ab3; padding-top: 10px; white-space: nowrap;
  }

  /* ── Table rows ── */
  .vessel-name { font-weight: 600; color: #e2e8f0; font-size: 13px; }
  .imo-text    { font-family: monospace; font-size: 12px; color: #8b9ab3; }
  .check-name  { font-size: 12px; color: #8b9ab3; }
  .group-text  { font-size: 11px; color: #8b9ab3; }
  .date-text   { font-size: 12px; color: #8b9ab3; }

  /* ── Status badges ── */
  .badge-todo {
    background: rgba(239,68,68,.15); color: #ef4444; border: 1px solid rgba(239,68,68,.3);
    padding: 2px 9px; border-radius: 20px; font-size: 11px; font-weight: 700;
    display: inline-flex; align-items: center; gap: 4px;
  }
  .badge-done {
    background: rgba(34,197,94,.15); color: #22c55e; border: 1px solid rgba(34,197,94,.3);
    padding: 2px 9px; border-radius: 20px; font-size: 11px; font-weight: 700;
    display: inline-flex; align-items: center; gap: 4px;
  }
  .status-dot { width: 6px; height: 6px; border-radius: 50%; background: currentColor; display: inline-block; }

  /* ── Customer badges ── */
  .cbadge { border-radius: 4px; padding: 2px 8px; font-size: 11px; text-transform: uppercase; font-weight: 700; letter-spacing: .5px; border: 1px solid; }
  .cb-vitol   { color: #60a5fa; border-color: rgba(96,165,250,.3);  background: #161b22; }
  .cb-teekay  { color: #a78bfa; border-color: rgba(167,139,250,.3); background: #161b22; }
  .cb-cmbtech { color: #2dd4bf; border-color: rgba(45,212,191,.3);  background: #161b22; }
  .cb-hafnia  { color: #f59e0b; border-color: rgba(245,158,11,.3);  background: #161b22; }
  .cb-default { color: #8b9ab3; border-color: #2d3748;              background: #161b22; }

  /* ── Detail panel ── */
  .stExpander { border: 1px solid #2d3748 !important; border-radius: 6px !important; background: transparent !important; }
  .stExpander > div:first-child { background: rgba(0,0,0,.2) !important; }
  .detail-field label { font-size: 10px; font-weight: 700; text-transform: uppercase; letter-spacing: .7px; color: #8b9ab3; display: block; margin-bottom: 3px; }
  .detail-field span  { font-size: 12px; color: #e2e8f0; font-family: monospace; word-break: break-all; }
  .detail-text {
    background: #161b22; border: 1px solid #2d3748; border-radius: 6px;
    padding: 10px 14px; font-size: 12px; color: #e2e8f0;
    line-height: 1.6; font-family: monospace; white-space: pre-wrap; word-break: break-word; margin-top: 4px;
  }
  .rec-text {
    background: rgba(0,180,216,.07); border: 1px solid rgba(0,180,216,.2); border-radius: 6px;
    padding: 10px 14px; font-size: 12px; color: #00b4d8; line-height: 1.6; margin-top: 4px;
  }

  /* ── Pagination ── */
  .pg-info { font-size: 12px; color: #8b9ab3; text-align: center; padding-top: 8px; }

  /* ── All Streamlit buttons — dark theme override ── */
  div[data-testid="stButton"] > button,
  button[data-testid="baseButton-secondary"],
  button[data-testid="baseButton-primary"] {
    background-color: #1e2530 !important;
    color: #e2e8f0 !important;
    border: 1px solid #2d3748 !important;
    border-radius: 6px !important;
    font-size: 13px !important;
  }
  div[data-testid="stButton"] > button:hover,
  button[data-testid="baseButton-secondary"]:hover,
  button[data-testid="baseButton-primary"]:hover {
    background-color: #2d3748 !important;
    color: #00b4d8 !important;
    border-color: #00b4d8 !important;
  }
  div[data-testid="stButton"] > button:disabled,
  button[data-testid="baseButton-secondary"]:disabled {
    opacity: 0.3 !important;
    cursor: not-allowed !important;
  }

  /* ── Misc ── */
  .stSpinner > div { border-top-color: #00b4d8 !important; }
  .stCaption, [data-testid="stCaptionContainer"] { color: #8b9ab3 !important; font-size: 12px !important; }
  hr { border-color: #2d3748 !important; margin: 4px 0 !important; }
  ::-webkit-scrollbar { width: 6px; height: 6px; }
  ::-webkit-scrollbar-track { background: #0d1117; }
  ::-webkit-scrollbar-thumb { background: #2d3748; border-radius: 3px; }
</style>
""", unsafe_allow_html=True)

# ── Constants ─────────────────────────────────────────────────────────────────
QUERY = """
    SELECT
        ERROR_ID, FILENAME,
        INGESTION_TIME::DATE::VARCHAR         AS INGESTION_TIME,
        DATASET_ID, DATASET, CHECK_GROUP, CHECK_NAME, CHECK_NUMBER,
        DETAILS, EVENT_NAME,
        EVENT_DATETIME::VARCHAR               AS EVENT_DATETIME,
        IMO,
        LAST_UPDATED::DATE::VARCHAR           AS LAST_UPDATED,
        LEG_END_DATETIME::DATE::VARCHAR       AS LEG_END_DATETIME,
        LEG_ID, LEG_MODE,
        LEG_START_DATETIME::DATE::VARCHAR     AS LEG_START_DATETIME,
        LEG_TYPE,
        PERIOD_END_DATE::VARCHAR              AS PERIOD_END_DATE,
        PERIOD_START_DATE::VARCHAR            AS PERIOD_START_DATE,
        PORT_FROM_CODE, PORT_TO_CODE, RECOMMENDATION, SEVERITY,
        VESSEL_NAME, YEAR, CUSTOMER_NAME, SHARED_BY, DNV_STATUS,
        VOYAGE_NR, SOURCE_ID, REPORT_ID,
        SOURCE_DATETIME::VARCHAR              AS SOURCE_DATETIME
    FROM prod_customer_data.dnv_integration.enriched_dnv_errors
    ORDER BY last_updated DESC
"""

PALETTE     = ['#00b4d8','#a78bfa','#2dd4bf','#f59e0b','#f472b6','#60a5fa','#22c55e','#ef4444','#fb923c','#34d399']
CUST_COLORS = {'vitol':'#60a5fa','teekay':'#a78bfa','cmbtech':'#2dd4bf','hafnia':'#f59e0b'}
MUTED_COLOR = '#8b9ab3'
TEXT_COLOR  = '#e2e8f0'
GRID_COLOR  = '#2d3748'
PLOT_BG     = '#161b22'
PAGE_SIZE   = 15


# ── Altair dark theme helper ──────────────────────────────────────────────────
def _dark(chart, height=240):
    """Wrap any Altair chart with the dashboard dark theme."""
    return (
        chart
        .properties(height=height, background=PLOT_BG)
        .configure_view(strokeWidth=0, fill=PLOT_BG)
        .configure_axis(
            gridColor=GRID_COLOR, labelColor=TEXT_COLOR, titleColor=MUTED_COLOR,
            tickColor=GRID_COLOR, domainColor=GRID_COLOR, labelFontSize=11,
            labelFont='Segoe UI, system-ui, sans-serif',
        )
        .configure_legend(
            labelColor=TEXT_COLOR, titleColor=MUTED_COLOR,
            fillColor=PLOT_BG, strokeColor=GRID_COLOR,
            labelFontSize=11, labelFont='Segoe UI, system-ui, sans-serif',
        )
    )


# ── Data loading ──────────────────────────────────────────────────────────────
@st.cache_data(ttl=300, show_spinner=False)
def load_data(_session) -> pd.DataFrame:
    df = _session.sql(QUERY).to_pandas()
    if 'DETAILS' in df.columns:
        df['DETAILS'] = df['DETAILS'].fillna('').str[:600]
    return df


# ── Session state defaults ────────────────────────────────────────────────────
for k, v in {'page': 1, 'sort_col': 'LAST_UPDATED', 'sort_asc': False, 'last_n': -1}.items():
    if k not in st.session_state:
        st.session_state[k] = v


# ── Load data ─────────────────────────────────────────────────────────────────
session = get_active_session()
with st.spinner("Fetching data from Snowflake…"):
    df = load_data(session)

total_rows = len(df)

# ── Header ────────────────────────────────────────────────────────────────────
hc1, hc2 = st.columns([3, 1])
with hc1:
    st.markdown(f"""
    <div class="dash-header">
      <div class="dash-header-left">
        <div class="logo">ZN</div>
        <div>
          <div class="dash-title">DNV Error Dashboard</div>
        </div>
      </div>
      <div class="dash-meta">
        <div class="meta-badge"><span class="live-dot"></span>Live</div>
        <div class="meta-badge">Records: <b>{total_rows:,}</b></div>
      </div>
    </div>
    """, unsafe_allow_html=True)
with hc2:
    st.markdown("<div style='height:14px'></div>", unsafe_allow_html=True)
    if st.button("↻  Refresh Data", use_container_width=True):
        st.cache_data.clear()
        st.rerun()


# ════════════════════════════════════════════════════════════════════════════════
# TABS
# ════════════════════════════════════════════════════════════════════════════════
tab_overview, tab_fixer = st.tabs(["📊   Overview", "🔧   Error Fixing"])


# ════════════════════════════════════════════════════════════════════════════════
# TAB 1 — OVERVIEW
# ════════════════════════════════════════════════════════════════════════════════
with tab_overview:

    # ── KPIs ──────────────────────────────────────────────────────────────────
    total     = total_rows
    todo      = int((df['DNV_STATUS'] == 'TODO').sum()) if 'DNV_STATUS' in df.columns else 0
    done      = int((df['DNV_STATUS'] == 'DONE').sum()) if 'DNV_STATUS' in df.columns else 0
    vessels   = int(df['VESSEL_NAME'].nunique())   if 'VESSEL_NAME'   in df.columns else 0
    customers = int(df['CUSTOMER_NAME'].nunique()) if 'CUSTOMER_NAME' in df.columns else 0
    todo_pct  = round(todo / total * 100) if total else 0
    done_pct  = round(done / total * 100) if total else 0

    kc = st.columns(5)
    for col, (cls, lbl, val, sub) in zip(kc, [
        ('kpi-blue',   'Total Errors',    f'{total:,}',     'across all customers'),
        ('kpi-red',    'Open (TODO)',      f'{todo:,}',      f'{todo_pct}% of total'),
        ('kpi-green',  'Resolved (DONE)',  f'{done:,}',      f'{done_pct}% resolution rate'),
        ('kpi-purple', 'Vessels Affected', f'{vessels:,}',   'unique vessels'),
        ('kpi-teal',   'Customers',        f'{customers:,}', 'active accounts'),
    ]):
        with col:
            st.markdown(f"""
            <div class="kpi-card {cls}">
              <div class="kpi-label">{lbl}</div>
              <div class="kpi-value">{val}</div>
              <div class="kpi-sub">{sub}</div>
            </div>""", unsafe_allow_html=True)

    st.markdown("<div style='height:8px'></div>", unsafe_allow_html=True)

    # ── Row 1: Status Doughnut + Customer Bar ──────────────────────────────────
    r1c1, r1c2 = st.columns(2)

    with r1c1:
        st.markdown("""<div class="chart-card">
          <div class="chart-title">Error Status Distribution</div>
          <div class="chart-sub">TODO vs DONE</div>""", unsafe_allow_html=True)

        sc = df['DNV_STATUS'].value_counts().reset_index()
        sc.columns = ['status', 'count']
        status_colors = ['#22c55e' if s == 'DONE' else '#ef4444' for s in sc['status']]
        chart = alt.Chart(sc).mark_arc(innerRadius=55, outerRadius=95).encode(
            theta=alt.Theta('count:Q', stack=True),
            color=alt.Color('status:N',
                scale=alt.Scale(domain=sc['status'].tolist(), range=status_colors),
                legend=alt.Legend(orient='right', title=None),
            ),
            tooltip=[alt.Tooltip('status:N', title='Status'), alt.Tooltip('count:Q', title='Count')],
        )
        st.altair_chart(_dark(chart, 230), use_container_width=True)
        st.markdown("</div>", unsafe_allow_html=True)

    with r1c2:
        st.markdown("""<div class="chart-card">
          <div class="chart-title">Errors by Customer</div>
          <div class="chart-sub">Total error count per account</div>""", unsafe_allow_html=True)

        cc = df['CUSTOMER_NAME'].value_counts().reset_index()
        cc.columns = ['customer', 'count']
        cc = cc.sort_values('count', ascending=False)
        cust_domain = cc['customer'].tolist()
        cust_range  = [CUST_COLORS.get((c or '').lower(), PALETTE[0]) for c in cust_domain]
        chart = alt.Chart(cc).mark_bar(cornerRadiusTopLeft=4, cornerRadiusTopRight=4).encode(
            x=alt.X('customer:N',
                sort=alt.EncodingSortField('count', order='descending'),
                axis=alt.Axis(labelAngle=0, title=None),
            ),
            y=alt.Y('count:Q', axis=alt.Axis(title=None)),
            color=alt.Color('customer:N',
                scale=alt.Scale(domain=cust_domain, range=cust_range),
                legend=None,
            ),
            tooltip=[alt.Tooltip('customer:N', title='Customer'), alt.Tooltip('count:Q', title='Errors')],
        )
        st.altair_chart(_dark(chart, 230), use_container_width=True)
        st.markdown("</div>", unsafe_allow_html=True)

    # ── Row 2: Top Error Types (horizontal) + Check Group (vertical) ───────────
    r2c1, r2c2 = st.columns(2)

    with r2c1:
        st.markdown("""<div class="chart-card">
          <div class="chart-title">Top Error Types</div>
          <div class="chart-sub">By CHECK_NAME frequency</div>""", unsafe_allow_html=True)

        cn = df['CHECK_NAME'].value_counts().head(10).reset_index()
        cn.columns = ['check_name', 'count']
        cn = cn.sort_values('count', ascending=True)
        cn['label'] = cn['check_name'].apply(lambda x: (str(x)[:34] + '…') if len(str(x)) > 34 else str(x))
        cn_domain = cn['check_name'].tolist()
        cn_range  = PALETTE[:len(cn)]
        chart = alt.Chart(cn).mark_bar(cornerRadiusTopRight=3, cornerRadiusBottomRight=3).encode(
            y=alt.Y('label:N',
                sort=alt.EncodingSortField('count', order='ascending'),
                axis=alt.Axis(title=None),
            ),
            x=alt.X('count:Q', axis=alt.Axis(title=None)),
            color=alt.Color('check_name:N',
                scale=alt.Scale(domain=cn_domain, range=cn_range),
                legend=None,
            ),
            tooltip=[alt.Tooltip('check_name:N', title='Error Type'), alt.Tooltip('count:Q', title='Count')],
        )
        st.altair_chart(_dark(chart, 310), use_container_width=True)
        st.markdown("</div>", unsafe_allow_html=True)

    with r2c2:
        st.markdown("""<div class="chart-card">
          <div class="chart-title">Check Group Breakdown</div>
          <div class="chart-sub">CII / ETS / FuelEU classification</div>""", unsafe_allow_html=True)

        gc = df['CHECK_GROUP'].dropna().value_counts().reset_index()
        gc.columns = ['check_group', 'count']
        gc = gc.sort_values('count', ascending=False)
        gc_domain = gc['check_group'].tolist()
        gc_range  = PALETTE[2:2 + len(gc)]
        chart = alt.Chart(gc).mark_bar(cornerRadiusTopLeft=3, cornerRadiusTopRight=3).encode(
            x=alt.X('check_group:N',
                sort=alt.EncodingSortField('count', order='descending'),
                axis=alt.Axis(labelAngle=0, title=None),
            ),
            y=alt.Y('count:Q', axis=alt.Axis(title=None)),
            color=alt.Color('check_group:N',
                scale=alt.Scale(domain=gc_domain, range=gc_range),
                legend=None,
            ),
            tooltip=[alt.Tooltip('check_group:N', title='Check Group'), alt.Tooltip('count:Q', title='Count')],
        )
        st.altair_chart(_dark(chart, 310), use_container_width=True)
        st.markdown("</div>", unsafe_allow_html=True)

    # ── Row 3: Ingestion Trend (2/3) + Dataset Doughnut (1/3) ─────────────────
    r3c1, r3c2 = st.columns([2, 1])

    with r3c1:
        st.markdown("""<div class="chart-card">
          <div class="chart-title">Ingestion Trend</div>
          <div class="chart-sub">Monthly error ingestion volume</div>""", unsafe_allow_html=True)

        tdf = df[df['INGESTION_TIME'].notna()].copy()
        tdf['YM'] = tdf['INGESTION_TIME'].str[:7]
        monthly = tdf.groupby('YM').size().reset_index(name='count').sort_values('YM')
        base  = alt.Chart(monthly).encode(
            x=alt.X('YM:O', axis=alt.Axis(title=None, labelAngle=-45)),
            y=alt.Y('count:Q', axis=alt.Axis(title=None)),
        )
        area  = base.mark_area(color='#00b4d8', opacity=0.10)
        line  = base.mark_line(color='#00b4d8', strokeWidth=2)
        pts   = base.mark_point(color='#00b4d8', size=40, filled=True).encode(
            tooltip=[alt.Tooltip('YM:O', title='Month'), alt.Tooltip('count:Q', title='Errors')]
        )
        st.altair_chart(_dark(area + line + pts, 210), use_container_width=True)
        st.markdown("</div>", unsafe_allow_html=True)

    with r3c2:
        st.markdown("""<div class="chart-card">
          <div class="chart-title">Dataset Source</div>
          <div class="chart-sub">Errors by source dataset</div>""", unsafe_allow_html=True)

        dsc = df['DATASET'].fillna('Unknown').value_counts().reset_index()
        dsc.columns = ['dataset', 'count']
        dsc['label'] = (
            dsc['dataset']
            .str.replace('Data Quality ', 'DQ ', regex=False)
            .str.replace(' V1', '', regex=False)
            .str.replace('Emissions Connect ', 'EC ', regex=False)
        )
        ds_domain = dsc['label'].tolist()
        ds_range  = PALETTE[:len(dsc)]
        chart = alt.Chart(dsc).mark_arc(innerRadius=42, outerRadius=80).encode(
            theta=alt.Theta('count:Q', stack=True),
            color=alt.Color('label:N',
                scale=alt.Scale(domain=ds_domain, range=ds_range),
                legend=alt.Legend(orient='bottom', title=None, columns=1),
            ),
            tooltip=[alt.Tooltip('dataset:N', title='Dataset'), alt.Tooltip('count:Q', title='Count')],
        )
        st.altair_chart(_dark(chart, 210), use_container_width=True)
        st.markdown("</div>", unsafe_allow_html=True)


# ════════════════════════════════════════════════════════════════════════════════
# TAB 2 — ERROR FIXING
# ════════════════════════════════════════════════════════════════════════════════
with tab_fixer:

    # ── Filters ───────────────────────────────────────────────────────────────
    st.markdown('<div class="search-header">🔍 Search Errors</div>', unsafe_allow_html=True)

    all_customers = sorted(df['CUSTOMER_NAME'].dropna().unique().tolist())
    all_checks    = sorted(df['CHECK_NAME'].dropna().unique().tolist())

    fc1, fc2, fc3, fc4 = st.columns(4)

    with fc1:
        sel_customer = st.selectbox("Company", ["All Customers"] + [c.upper() for c in all_customers], key="filt_customer")
    with fc2:
        if sel_customer != "All Customers":
            mask = df['CUSTOMER_NAME'].str.upper() == sel_customer
            avail_vessels = sorted(df.loc[mask, 'VESSEL_NAME'].dropna().unique().tolist())
        else:
            avail_vessels = sorted(df['VESSEL_NAME'].dropna().unique().tolist())
        sel_vessel = st.selectbox("Vessel Name", ["All Vessels"] + avail_vessels, key="filt_vessel")
    with fc3:
        sel_imo = st.text_input("IMO Number", placeholder="e.g. 9484077", key="filt_imo")
    with fc4:
        sel_status = st.selectbox("Status", ["All", "TODO (Open)", "DONE (Resolved)"], key="filt_status")

    fc5, _ = st.columns([2, 4])
    with fc5:
        sel_check = st.selectbox("Check Name / Error Type", ["All Error Types"] + all_checks, key="filt_check")

    # ── Apply filters ─────────────────────────────────────────────────────────
    fdf = df.copy()
    if sel_customer != "All Customers":
        fdf = fdf[fdf['CUSTOMER_NAME'].str.upper() == sel_customer]
    if sel_vessel != "All Vessels":
        fdf = fdf[fdf['VESSEL_NAME'] == sel_vessel]
    if sel_imo.strip():
        fdf = fdf[fdf['IMO'].fillna('').astype(str).str.contains(sel_imo.strip(), na=False)]
    if sel_status == "TODO (Open)":
        fdf = fdf[fdf['DNV_STATUS'] == 'TODO']
    elif sel_status == "DONE (Resolved)":
        fdf = fdf[fdf['DNV_STATUS'] == 'DONE']
    if sel_check != "All Error Types":
        fdf = fdf[fdf['CHECK_NAME'] == sel_check]

    # ── Sorting ───────────────────────────────────────────────────────────────
    s_col = st.session_state.sort_col
    s_asc = st.session_state.sort_asc
    if s_col in fdf.columns:
        fdf = fdf.sort_values(s_col, ascending=s_asc, na_position='last')

    total_filtered = len(fdf)

    if st.session_state.last_n != total_filtered:
        st.session_state.page = 1
        st.session_state.last_n = total_filtered

    total_pages  = max(1, (total_filtered + PAGE_SIZE - 1) // PAGE_SIZE)
    current_page = min(st.session_state.page, total_pages)
    start = (current_page - 1) * PAGE_SIZE
    end   = min(start + PAGE_SIZE, total_filtered)

    # ── Results count ─────────────────────────────────────────────────────────
    st.markdown(
        f"<div style='font-size:13px;color:{MUTED_COLOR};margin:12px 0 10px 0'>"
        f"Showing <strong style='color:{TEXT_COLOR}'>{total_filtered:,}</strong> errors</div>",
        unsafe_allow_html=True,
    )

    # ── Column definitions ────────────────────────────────────────────────────
    COLS   = ['VESSEL_NAME', 'IMO', 'CUSTOMER_NAME', 'CHECK_NAME', 'CHECK_GROUP', 'LAST_UPDATED', 'DNV_STATUS']
    LABELS = ['Vessel',      'IMO', 'Customer',      'Error Type', 'Check Group', 'Last Updated', 'Status']
    WIDTHS = [2.5, 1.1, 1.5, 2.8, 1.3, 1.3, 1.0]

    # ── Sort control bar ──────────────────────────────────────────────────────
    sc0, sc1, sc2, _ = st.columns([0.6, 2.2, 1.0, 7])
    with sc0:
        st.markdown('<div class="sort-label">Sort by</div>', unsafe_allow_html=True)
    with sc1:
        sort_label_now = LABELS[COLS.index(s_col)] if s_col in COLS else 'Last Updated'
        new_label = st.selectbox(
            "sort_col", LABELS,
            index=LABELS.index(sort_label_now),
            key="sort_col_sel",
            label_visibility="collapsed",
        )
        new_col = COLS[LABELS.index(new_label)]
        if new_col != st.session_state.sort_col:
            st.session_state.sort_col = new_col
            st.session_state.sort_asc = False
            st.rerun()
    with sc2:
        if st.button("▲ Asc" if s_asc else "▼ Desc", key="sort_dir", use_container_width=True):
            st.session_state.sort_asc = not st.session_state.sort_asc
            st.rerun()

    # ── Styled column header row (markdown, not buttons — perfect alignment) ──
    hdr_cols = st.columns(WIDTHS)
    for hc, col_key, lbl in zip(hdr_cols, COLS, LABELS):
        with hc:
            is_active = col_key == s_col
            arrow     = (' ▲' if s_asc else ' ▼') if is_active else ''
            cls       = 'th-cell active' if is_active else 'th-cell'
            st.markdown(f'<div class="{cls}">{lbl}{arrow}</div>', unsafe_allow_html=True)

    # ── Rows ──────────────────────────────────────────────────────────────────
    if total_filtered == 0:
        st.markdown(
            "<div style='text-align:center;padding:60px 0;color:#8b9ab3;font-size:14px;'>"
            "🔍 No errors match your criteria.</div>",
            unsafe_allow_html=True,
        )
    else:
        for i, (_, row) in enumerate(fdf.iloc[start:end].iterrows()):
            cust_key = (row.get('CUSTOMER_NAME') or '').lower()
            cust_cls = cust_key if cust_key in ('vitol', 'teekay', 'cmbtech', 'hafnia') else 'default'
            status   = row.get('DNV_STATUS') or '—'
            sbadge   = f'<span class="badge-{status.lower()}"><span class="status-dot"></span>{status}</span>'
            cn_val   = str(row.get('CHECK_NAME') or '—')
            cn_short = cn_val[:42] + '…' if len(cn_val) > 42 else cn_val

            row_cols = st.columns(WIDTHS)
            with row_cols[0]:
                st.markdown(f'<span class="vessel-name">{row.get("VESSEL_NAME") or "—"}</span>', unsafe_allow_html=True)
            with row_cols[1]:
                st.markdown(f'<span class="imo-text">{row.get("IMO") or "—"}</span>', unsafe_allow_html=True)
            with row_cols[2]:
                st.markdown(f'<span class="cbadge cb-{cust_cls}">{(row.get("CUSTOMER_NAME") or "").upper()}</span>', unsafe_allow_html=True)
            with row_cols[3]:
                st.markdown(f'<span class="check-name" title="{cn_val}">{cn_short}</span>', unsafe_allow_html=True)
            with row_cols[4]:
                st.markdown(f'<span class="group-text">{row.get("CHECK_GROUP") or "—"}</span>', unsafe_allow_html=True)
            with row_cols[5]:
                st.markdown(f'<span class="date-text">{row.get("LAST_UPDATED") or "—"}</span>', unsafe_allow_html=True)
            with row_cols[6]:
                st.markdown(sbadge, unsafe_allow_html=True)

            with st.expander("▶  View Details", expanded=False):
                d1, d2, d3, d4 = st.columns(4)
                err_id = str(row.get('ERROR_ID') or '')
                meta   = [
                    ('Error ID',  err_id),
                    ('IMO',       str(row.get('IMO') or '—')),
                    ('Year',      str(row.get('YEAR') or '—')),
                    ('Dataset',   str(row.get('DATASET') or '—')),
                    ('Leg Mode',  str(row.get('LEG_MODE') or '—')),
                    ('Port From', str(row.get('PORT_FROM_CODE') or '—')),
                    ('Port To',   str(row.get('PORT_TO_CODE') or '—')),
                    ('Check #',   str(row.get('CHECK_NUMBER') or '—')),
                    ('Leg Start', str(row.get('LEG_START_DATETIME') or '—')),
                    ('Leg End',   str(row.get('LEG_END_DATETIME') or '—')),
                    ('Event',     str(row.get('EVENT_NAME') or '—')),
                    ('Voyage Nr', str(row.get('VOYAGE_NR') or '—')),
                ]
                for j, (lbl, val) in enumerate(meta):
                    with [d1, d2, d3, d4][j % 4]:
                        st.markdown(f'<div class="detail-field"><label>{lbl}</label><span>{val}</span></div>', unsafe_allow_html=True)

                details_txt = str(row.get('DETAILS') or '').strip()
                rec_txt     = str(row.get('RECOMMENDATION') or '').strip()
                if details_txt:
                    st.markdown('<div style="margin-top:10px;font-size:10px;font-weight:700;text-transform:uppercase;letter-spacing:.7px;color:#8b9ab3;">Error Details</div>', unsafe_allow_html=True)
                    st.markdown(f'<div class="detail-text">{details_txt}</div>', unsafe_allow_html=True)
                if rec_txt:
                    st.markdown('<div style="margin-top:10px;font-size:10px;font-weight:700;text-transform:uppercase;letter-spacing:.7px;color:#8b9ab3;">Recommendation</div>', unsafe_allow_html=True)
                    st.markdown(f'<div class="rec-text">{rec_txt}</div>', unsafe_allow_html=True)

            st.markdown("<hr>", unsafe_allow_html=True)

    # ── Pagination ────────────────────────────────────────────────────────────
    if total_pages > 1:
        st.markdown("<div style='height:4px'></div>", unsafe_allow_html=True)
        page_nums = sorted({1, total_pages, *range(max(1, current_page - 1), min(total_pages + 1, current_page + 2))})
        pg_cols   = st.columns([1.5] + [0.7] * len(page_nums) + [1.5])

        with pg_cols[0]:
            if st.button("‹ Prev", disabled=(current_page == 1), use_container_width=True):
                st.session_state.page = current_page - 1
                st.rerun()

        prev_p = None
        for btn_i, pg in enumerate(page_nums):
            if prev_p is not None and pg - prev_p > 1:
                with pg_cols[btn_i + 1]:
                    st.markdown("<div style='text-align:center;color:#8b9ab3;padding-top:6px'>…</div>", unsafe_allow_html=True)
            with pg_cols[btn_i + 1]:
                label = f"**{pg}**" if pg == current_page else str(pg)
                if st.button(label, key=f"pg_{pg}", use_container_width=True):
                    st.session_state.page = pg
                    st.rerun()
            prev_p = pg

        with pg_cols[-1]:
            if st.button("Next ›", disabled=(current_page == total_pages), use_container_width=True):
                st.session_state.page = current_page + 1
                st.rerun()

        st.markdown(
            f"<div class='pg-info'>Page {current_page} of {total_pages} &nbsp;·&nbsp; "
            f"Showing {start + 1}–{end} of {total_filtered:,}</div>",
            unsafe_allow_html=True,
        )
