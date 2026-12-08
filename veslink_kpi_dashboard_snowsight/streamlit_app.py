"""
Veslink Outbound KPIs - Streamlit in Snowflake (Snowsight) version of
veslink_kpi_dashboard/app/pages/11_KPI_Dashboard.py.

Differences from the local page:
- Snowflake access uses the active Snowpark session (utils/snowflake_session.py), no login.
- DATABASE is fixed to PROD below (no .env in Snowsight). Change it to STAGE_CUSTOMER_DATA if needed.
- The "Update Google Sheet now" button is removed: Snowsight apps have no internet access
  unless an external access integration is set up. The "Open Google Sheet" link stays.
Everything is read-only (SELECT only).
"""
import os

os.environ.setdefault("MPLCONFIGDIR", "/tmp")  # matplotlib needs a writable cache dir

from utils import snowflake_session as snowflake_engine
from utils.pdf_report import build_tenant_pdf
from utils.kpi_utils import (
    KPI_DEFINITIONS,
    build_kpis,
    build_report_tables,
    build_report_xlsx,
        load_kpi_daily as _load_kpi_daily,
    load_resubmitted_reports as _load_resubmitted_reports,
)
import datetime as dt
import streamlit as st
import pandas as pd

st.set_page_config(
    page_title="KPI_Dashboard", layout="wide", initial_sidebar_state="expanded"
)


DATABASE = "PROD_CUSTOMER_DATA"  # or "STAGE_CUSTOMER_DATA"
SCHEMA = "vessel_reporting"
SHEET_URL = "https://docs.google.com/spreadsheets/d/143GLMhT1T4rji2Lf9lJPHL9y0oaULyiQFQVcRR3yuL0/edit"



def initialize_session_state():
    """
    Initialize Streamlit session state variables.
    """

    if "min_date" not in st.session_state:
        st.session_state.min_date = dt.date(2024, 1, 1)
    if "max_date" not in st.session_state:
        st.session_state.max_date = dt.date.today()

    if "tenant" not in st.session_state:
        st.session_state.tenant = "All"
    if "granularity" not in st.session_state:
        st.session_state.granularity = "Month"

    return




@st.cache_data(ttl=3600)
def load_kpi_daily():
    return _load_kpi_daily(snowflake_engine.run_query, DATABASE, SCHEMA)


@st.cache_data(ttl=3600)
def load_resubmitted_reports():
    return _load_resubmitted_reports(snowflake_engine.run_query, DATABASE, SCHEMA)


@st.cache_data(ttl=3600)
def load_success_data(start_date, end_date, tenant):
    """
    Successful submissions (same columns as the Success Dashboard).
    """

    fetch_query = f"""
    SELECT s.tenant, s.imo, v.vessel_name, s.reference_id, s.report_type,
           s.template_report_type, s.submitted_date_utc, s.formerrors, s.formstatus,
           s.message AS success_message, s.key_path
    FROM {DATABASE}.{SCHEMA}.veslink_submit s
    LEFT JOIN (
        SELECT imo, MAX(vessel_name) AS vessel_name
        FROM prod_customer_data.veson_outbound.vessel_reporting_raw_reports_flattened
        GROUP BY imo
    ) v ON s.imo = v.imo
    WHERE s.success = true
      AND s.submitted_date_utc::date BETWEEN %(start_date)s AND %(end_date)s
      AND (%(tenant)s = 'All' OR s.tenant = %(tenant)s)
    """
    return snowflake_engine.run_query(
        fetch_query, start_date=start_date, end_date=end_date, tenant=tenant
    )


@st.cache_data(ttl=3600)
def load_error_data(start_date, end_date, tenant):
    """
    Internal errors + failed submissions (same columns as the Error Dashboard),
    with a KPI_CATEGORY column so blocked reports can be told apart from failures.
    """

    fetch_query = f"""
    SELECT e.tenant, e.imo, v.vessel_name, e.reference_id, e.report_type,
           e.template_report_type, e.submitted_date_utc, e.error_type, e.error_message,
           IFF(e.error_type IN ('Duplicate report', 'Zero ROB'), 'Blocked', 'Failure') AS kpi_category
    FROM {DATABASE}.{SCHEMA}.veson_outbound_internal_error_logs e
    LEFT JOIN (
        SELECT imo, MAX(vessel_name) AS vessel_name
        FROM prod_customer_data.veson_outbound.vessel_reporting_raw_reports_flattened
        GROUP BY imo
    ) v ON e.imo = v.imo
    WHERE e.submitted_date_utc::date BETWEEN %(start_date)s AND %(end_date)s
      AND (%(tenant)s = 'All' OR e.tenant = %(tenant)s)

    UNION

    SELECT s.tenant, s.imo, v.vessel_name, s.reference_id, s.report_type,
           s.template_report_type, s.submitted_date_utc,
           'submission' AS error_type, s.message AS error_message,
           'Failure' AS kpi_category
    FROM {DATABASE}.{SCHEMA}.veslink_submit s
    LEFT JOIN (
        SELECT imo, MAX(vessel_name) AS vessel_name
        FROM prod_customer_data.veson_outbound.vessel_reporting_raw_reports_flattened
        GROUP BY imo
    ) v ON s.imo = v.imo
    WHERE s.success = false
      AND s.submitted_date_utc::date BETWEEN %(start_date)s AND %(end_date)s
      AND (%(tenant)s = 'All' OR s.tenant = %(tenant)s)
    """
    return snowflake_engine.run_query(
        fetch_query, start_date=start_date, end_date=end_date, tenant=tenant
    )


def filter_data(df):
    """
    Apply user-selected filters to the DataFrame via a Streamlit sidebar interface.
    """

    with st.sidebar:
        with st.expander("Filters", expanded=True):
            with st.form(key="form_sidebar_filters", border=False):
                date_range = st.date_input(
                    label="Select Date Range",
                    value=(dt.date.today() - dt.timedelta(days=183), dt.date.today()),
                    min_value=st.session_state.min_date,
                    max_value=st.session_state.max_date,
                    key="date_filter",
                )

                st.session_state.granularity = st.radio(
                    "Group by",
                    ["Month", "Week"],
                    horizontal=True,
                    key="granularity_filter",
                )

                tenant_options = ["All"] + sorted(df["TENANT"].dropna().unique())
                st.session_state.tenant = st.selectbox(
                    "Select Tenant", tenant_options, index=0, key="tenant_filter"
                )

                st.form_submit_button(
                    label="Search", type="primary", use_container_width=True
                )

            if isinstance(date_range, (tuple, list)) and len(date_range) == 2:
                start_date, end_date = date_range
            else:
                start_date = end_date = (
                    date_range[0] if isinstance(date_range, (tuple, list)) else date_range
                )

            mask = df["DAY"].dt.date.between(start_date, end_date)
            if st.session_state.tenant != "All":
                mask &= df["TENANT"] == st.session_state.tenant

            df = df[mask]

    return df, start_date, end_date



def kpi_cards(kpi, granularity, end_date):
    """
    Latest complete period vs the one before it.
    A period still in progress (e.g. the current month) is left out of the cards
    so a few days aren't compared with a full month; it stays in the table.
    """

    if kpi.empty:
        st.info("No data for the selected filters.")
        return

    if granularity == "Week":
        last_complete = end_date.weekday() == 6  # Sunday
    else:
        last_complete = (end_date + dt.timedelta(days=1)).day == 1
    note = ""
    if not last_complete and len(kpi) > 1:
        note = f" — {kpi.iloc[-1]['Period']} is still in progress, so it's only in the table"
        kpi = kpi.iloc[:-1]

    cur = kpi.iloc[-1]
    prev = kpi.iloc[-2] if len(kpi) > 1 else None

    def delta(col, fmt="{:+,.0f}"):
        if prev is None:
            return None
        return fmt.format(cur[col] - prev[col])

    st.caption(
        f"Latest complete {granularity.lower()}: **{cur['Period']}**"
        + (f" (change vs {prev['Period']})" if prev is not None else "")
        + note
    )
    c = st.columns(6)
    c[0].metric("Submissions", f"{cur['Submissions']:,}", delta("Submissions"))
    c[1].metric(
        "Failure %",
        f"{cur['Failure %']:.2f}%",
        delta("Failure %", "{:+.2f} pts"),
        delta_color="inverse",
        help=f"{cur['Failures']:,} failures",
    )
    c[2].metric(
        "Errors on successful %",
        f"{cur['Errors on successful %']:.2f}%",
        delta("Errors on successful %", "{:+.2f} pts"),
        delta_color="inverse",
        help=f"{cur['Errors on successful']:,} successful submissions with form errors",
    )
    c[3].metric(
        "Blocked %",
        f"{cur['Blocked %']:.2f}%",
        delta("Blocked %", "{:+.2f} pts"),
        delta_color="off",
        help=f"{cur['Blocked']:,} blocked",
    )
    c[4].metric(
        "Resubmitted %",
        f"{cur['Resubmitted %']:.2f}%",
        delta("Resubmitted %", "{:+.2f} pts"),
        delta_color="inverse",
        help=f"{cur['Resubmitted reports']:,} resubmitted reports",
    )
    c[5].metric(
        "Avg age of resubmitted",
        f"{cur['Avg age of resubmitted (days)']:.2f} d",
        delta("Avg age of resubmitted (days)", "{:+.2f} d"),
        delta_color="inverse",
        help=(
            f"Median {cur['Median age of resubmitted (days)']:.2f} d; "
            f"{cur['Resubmitted >30 days old %']:.1f}% of resubmitted reports are older than 30 days"
        ),
    )


def report_sidebar(df_all, resub_all):
    """
    Download the standard report (last 12 months, last 12 weeks, tenants for the last
    complete month) and push the same report to the Google Sheet's live tab.
    The report ignores the sidebar filters so it always matches the Google Sheet.
    """

    with st.sidebar:
        with st.expander("Report", expanded=True):
            now = dt.datetime.now(dt.timezone.utc)
            tables = build_report_tables(df_all, resub_all, today=now.date())
            st.download_button(
                "Download report",
                data=build_report_xlsx(tables, now),
                file_name=f"veslink_kpi_report_{now:%Y-%m-%d}.xlsx",
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                type="primary",
                use_container_width=True,
                key="download_report",
            )
            st.caption(
                "Last 12 months, last 12 weeks and tenants for the last complete month. "
                "Not affected by the filters above."
            )
            st.link_button("Open Google Sheet", SHEET_URL, use_container_width=True)
            st.caption(
                "The sheet is refreshed daily by the report job "
                "(it can't be written from Snowsight)."
            )

        with st.expander("Tenant PDF report", expanded=True):
            tenants = ["All"] + sorted(df_all["TENANT"].dropna().unique().tolist())
            pdf_tenant = st.selectbox(
                "Tenant", tenants, key="pdf_tenant",
                format_func=lambda t: "All tenants" if t == "All" else t,
            )
            if st.button("Create PDF", use_container_width=True, key="create_pdf"):
                with st.spinner(f"Building PDF for {pdf_tenant}..."):
                    st.session_state["pdf_bytes"] = build_tenant_pdf(
                        df_all, resub_all, pdf_tenant, snowflake_engine.run_query, DATABASE,
                    )
                    st.session_state["pdf_for"] = pdf_tenant
            if st.session_state.get("pdf_bytes") and st.session_state.get("pdf_for") == pdf_tenant:
                name = "all_tenants" if pdf_tenant == "All" else pdf_tenant
                st.download_button(
                    "Download PDF",
                    data=st.session_state["pdf_bytes"],
                    file_name=f"veslink_report_{name}_{dt.date.today():%Y-%m-%d}.pdf",
                    mime="application/pdf",
                    type="primary",
                    use_container_width=True,
                    key="download_pdf",
                )
            st.caption(
                "Summary in plain words, charts for the last 6 months and 12 weeks, "
                "top problems and vessels for the last complete month. "
                "Not affected by the filters above."
            )


def table_window(start_date, end_date, key):
    """
    Row-level tables are limited to their own window (default: last 7 days of the
    selected range, like the Error Dashboard) so the page stays fast.
    """

    default_start = max(start_date, end_date - dt.timedelta(days=7))
    window = st.date_input(
        "Rows from",
        value=(default_start, end_date),
        min_value=start_date,
        max_value=end_date,
        key=key,
    )
    if isinstance(window, (tuple, list)) and len(window) == 2:
        return window[0], window[1]
    one = window[0] if isinstance(window, (tuple, list)) else window
    return one, one


def create_dashboard(df, resub, start_date, end_date):
    with st.spinner("Creating Visuals..."):
        st.markdown(
            "<h1 style='text-align: center;'>Veslink Outbound KPIs</h1>",
            unsafe_allow_html=True,
        )
        st.divider()

        granularity = st.session_state.granularity
        tenant = st.session_state.tenant

        tab_kpi, tab_success, tab_error = st.tabs(["KPIs", "Success", "Error"])

        with tab_kpi:
            kpi = build_kpis(df, granularity, resub)
            kpi_cards(kpi, granularity, end_date)

            st.markdown(
                f"<h2 style='text-align: left;'>{granularity} to {granularity.lower()}</h2>",
                unsafe_allow_html=True,
            )
            st.dataframe(
                kpi,
                hide_index=True,
                use_container_width=True,
                column_order=(
                    "Period",
                    "Submissions",
                    "Failures",
                    "Failure %",
                    "Errors on successful",
                    "Errors on successful %",
                    "Blocked",
                    "Blocked %",
                    "Resubmitted reports",
                    "Resubmitted %",
                    "Avg age of resubmitted (days)",
                    "Median age of resubmitted (days)",
                    "Resubmitted >30 days old %",
                ),
                column_config={
                    c: st.column_config.NumberColumn(format="%.2f%%")
                    for c in (
                        "Failure %",
                        "Errors on successful %",
                        "Blocked %",
                        "Resubmitted %",
                        "Resubmitted >30 days old %",
                    )
                },
            )

            chart_df = kpi.set_index("Period")
            left, right = st.columns(2)
            with left:
                st.markdown("**Volumes**")
                st.bar_chart(
                    chart_df[["Successful", "Failures", "Blocked"]],
                    stack=True,
                )
            with right:
                st.markdown("**Rates (%)**")
                st.line_chart(
                    chart_df[
                        [
                            "Failure %",
                            "Errors on successful %",
                            "Blocked %",
                            "Resubmitted %",
                        ]
                    ]
                )

            left, right = st.columns(2)
            with left:
                st.markdown("**Resubmitted reports**")
                st.bar_chart(chart_df[["Resubmitted reports"]])
            with right:
                st.markdown("**Age of resubmitted report (days)**")
                st.line_chart(
                    chart_df[
                        [
                            "Avg age of resubmitted (days)",
                            "Median age of resubmitted (days)",
                        ]
                    ]
                )

            with st.expander("Breakdown"):
                st.dataframe(
                    kpi,
                    hide_index=True,
                    use_container_width=True,
                    column_order=(
                        "Period",
                        "Received",
                        "Submissions",
                        "Successful",
                        "Failed submissions (Veslink)",
                        "Transformation errors",
                        "Blocked: duplicate",
                        "Blocked: zero ROB",
                        "Distinct reports",
                        "Resubmitted reports",
                    ),
                )

            if tenant == "All":
                st.markdown(
                    "<h2 style='text-align: left;'>Tenant Specific KPIs</h2>",
                    unsafe_allow_html=True,
                )
                rows = []
                for t, tdf in df.groupby("TENANT"):
                    one = build_kpis(tdf, "All", resub[resub["TENANT"] == t])
                    if not one.empty:
                        r = one.iloc[0].to_dict()
                        r["Tenant"] = t
                        rows.append(r)
                if rows:
                    st.caption(
                        f"Whole selected range: {start_date} to {end_date}"
                    )
                    st.dataframe(
                        pd.DataFrame(rows).sort_values("Submissions", ascending=False),
                        hide_index=True,
                        use_container_width=True,
                        column_order=(
                            "Tenant",
                            "Submissions",
                            "Failures",
                            "Failure %",
                            "Errors on successful %",
                            "Blocked %",
                            "Resubmitted %",
                            "Avg age of resubmitted (days)",
                            "Median age of resubmitted (days)",
                        ),
                        column_config={
                            c: st.column_config.NumberColumn(format="%.2f%%")
                            for c in (
                                "Failure %",
                                "Errors on successful %",
                                "Blocked %",
                                "Resubmitted %",
                            )
                        },
                    )

            with st.expander("KPI definitions"):
                st.markdown(KPI_DEFINITIONS)

        with tab_success:
            st.markdown(
                "<h2 style='text-align: left;'>Successful submissions</h2>",
                unsafe_allow_html=True,
            )
            s_start, s_end = table_window(start_date, end_date, "success_window")
            with st.spinner("Loading successful submissions..."):
                sdf = load_success_data(s_start, s_end, tenant)
            if not sdf.empty:
                sdf["IMO"] = sdf["IMO"].astype(str)
                only_errors = st.checkbox(
                    "Show only successful submissions with form errors",
                    key="success_only_errors",
                )
                if only_errors:
                    fe = sdf["FORMERRORS"].astype(str).str.strip()
                    sdf = sdf[~fe.isin(["", "[]", "None", "null", "nan"])]
            st.caption(f"{len(sdf):,} rows")
            st.dataframe(sdf, hide_index=True, use_container_width=True)

        with tab_error:
            st.markdown(
                "<h2 style='text-align: left;'>Errors and blocked reports</h2>",
                unsafe_allow_html=True,
            )
            e_start, e_end = table_window(start_date, end_date, "error_window")
            with st.spinner("Loading errors..."):
                edf = load_error_data(e_start, e_end, tenant)
            if not edf.empty:
                edf["IMO"] = edf["IMO"].astype(str)
                c1, c2 = st.columns(2)
                category = c1.selectbox(
                    "Category", ["All", "Failure", "Blocked"], key="error_category"
                )
                error_types = ["All"] + sorted(edf["ERROR_TYPE"].dropna().unique())
                error_type = c2.selectbox(
                    "Error Type", error_types, key="error_type_tab"
                )
                if category != "All":
                    edf = edf[edf["KPI_CATEGORY"] == category]
                if error_type != "All":
                    edf = edf[edf["ERROR_TYPE"] == error_type]
            st.caption(f"{len(edf):,} rows")
            st.dataframe(edf, hide_index=True, use_container_width=True)
    pass


def main():
    with st.spinner("Loading Data..."):
        initialize_session_state()
        df = load_kpi_daily()
        resub = load_resubmitted_reports()

    with st.spinner("Preparing Data..."):
        filtered_df, start_date, end_date = filter_data(df)
        report_sidebar(df, resub)
        rmask = resub["DAY"].dt.date.between(start_date, end_date)
        if st.session_state.tenant != "All":
            rmask &= resub["TENANT"] == st.session_state.tenant
        filtered_resub = resub[rmask]

    create_dashboard(filtered_df, filtered_resub, start_date, end_date)
    pass


if __name__ == "__main__":
    main()
