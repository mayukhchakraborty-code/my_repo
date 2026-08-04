"""
Veslink Outbound - Replay Payload Generator + KPI Dashboard (Snowsight Streamlit App)

v2 of streamlit_app.py. Keeps the original two modules unchanged and adds a
third: KPI Dashboard (Linear ONB-2821 -
https://linear.app/zeronorth/issue/ONB-2821/dashboardingactions-for-veslink-outbound-errors).

Per Nicholas Wright's scoped-down ask on that ticket, tracked week-over-week
or month-over-month:
  - Number of Submissions
  - Number/% of Failures (excluding those intentionally blocked)
  - Number/% of Errors on Successfully submitted reports
  - Number/% Blocked reports
  - Number/% resubmitted reports (second+ version of the same imo/reference_id)
  - Average age of a resubmitted report (first submission -> latest submission)

Two tables back this, both under prod_customer_data.vessel_reporting. Column
names confirmed against `desc table` output - the table *names* read like
they'd be the other way round, so this is spelled out explicitly:
  - veslink_submit: one row per attempt to transform a raw ZN report into a
    Veson XML form (columns: SUCCESS, FORMSTATUS, FORMERRORS, MESSAGE, ...).
    SUCCESS='false' rows never made it to Veslink at all - some of those are
    genuine failures, some are intentional business-rule holds (vessel
    inactive, ETA missing, etc.) we classify as "blocked" via
    BLOCKED_MESSAGE_PATTERNS below. SUCCESS='true' rows made it to
    submission; MESSAGE='Form Submitted with Errors' means it went out with
    a warning attached, hence "Errors" module here. SUCCESS is VARCHAR
    ('true'/'false' text), not BOOLEAN.
  - raw_reports_flattened_bookkeeping: one row per submission actually sent
    to Veslink (columns: STATUS, EXTERNAL_MESSAGE_ID, INGESTION_TIME, ...).
    STATUS is 'ok' or 'error:<reason>' - an 'error' row still carries an
    EXTERNAL_MESSAGE_ID, i.e. Veslink accepted it but flagged something.
    Grouping this table by (tenant, imo, reference_id) surfaces
    resubmissions: more than one row for the same report is a newer version
    of the same report being sent again.

The "blocked" classification is a heuristic over free-text MESSAGE content -
there's no dedicated flag for it in either table. BLOCKED_MESSAGE_PATTERNS
is deliberately a short, editable list at the top of this file; the
dashboard's "Blocked-report classification" expander shows exactly which
observed messages matched it so it can be corrected without touching SQL.

Original two modules unchanged: see streamlit_app.py for their own history.
"""

import json
from datetime import datetime, time, timedelta

import pandas as pd
import streamlit as st
from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Veslink Outbound Replay Tool", layout="wide")

session = get_active_session()

EXTERNAL_ID_QUERY = """
    select external_message_id
    from prod_customer_data.veson_outbound.VESSEL_REPORTING_RAW_REPORTS_FLATTENED
    where tenant = ?
      and reference_id = ?
      and imo = ?
    qualify(ROW_NUMBER() OVER(PARTITION BY reference_id, imo ORDER BY ingestion_time DESC) = 1)
"""

SEARCH_QUERY = """
    select vessel_name, imo, customer_name as tenant, period_end_gmt as end_time_gmt, source_id as reference_id
    from prod_access.mda_reports.reports
    where data_source = 'vessel_reporting'
      and customer_name = ?
      and imo = ?
      and vessel_name = ?
      and period_end_gmt between ? and ?
    order by period_end_gmt desc
"""

DISTINCT_TENANTS_QUERY = """
    select distinct customer_name
    from prod_access.mda_reports.reports
    where data_source = 'vessel_reporting'
    order by customer_name
"""

VESSEL_IMO_PAIRS_QUERY = """
    select distinct vessel_name, imo
    from prod_access.mda_reports.reports
    where data_source = 'vessel_reporting'
      and customer_name = ?
    order by vessel_name
"""

REQUIRED_COLS = ["tenant", "imo", "reference_id"]
MANUAL_COLS = ["Tenant", "IMO", "Reference ID"]
SEARCH_RESULT_COLS = ["tenant", "vessel_name", "imo", "end_time_gmt", "reference_id"]


# ---------------------------------------------------------------------------
# Shared helpers
# ---------------------------------------------------------------------------

def map_columns(df):
    """Rename uploaded CSV columns to tenant/imo/reference_id (case-insensitive)."""
    rename = {}
    for col in df.columns:
        clean = str(col).lower().strip().replace("_", "").replace(" ", "")
        if "tenant" in clean or "company" in clean:
            rename[col] = "tenant"
        elif "reference" in clean or "code" in clean:
            rename[col] = "reference_id"
        elif "imo" in clean or clean == "id":
            rename[col] = "imo"
    df = df.rename(columns=rename)
    missing = [c for c in REQUIRED_COLS if c not in df.columns]
    return df, missing


def parse_imo(value):
    value = str(value).strip()
    try:
        return int(value)
    except ValueError:
        return value


@st.cache_data(show_spinner=False)
def query_external_id(tenant, reference_id, imo):
    rows = session.sql(EXTERNAL_ID_QUERY, params=[tenant, reference_id, imo]).collect()
    if rows and rows[0]["EXTERNAL_MESSAGE_ID"] is not None:
        return str(rows[0]["EXTERNAL_MESSAGE_ID"])
    return None


@st.cache_data(show_spinner=False)
def get_distinct_tenants():
    rows = session.sql(DISTINCT_TENANTS_QUERY).collect()
    return sorted(r["CUSTOMER_NAME"] for r in rows if r["CUSTOMER_NAME"])


@st.cache_data(show_spinner=False)
def get_vessel_imo_pairs(tenant):
    rows = session.sql(VESSEL_IMO_PAIRS_QUERY, params=[tenant]).collect()
    return pd.DataFrame(
        [{"vessel_name": r["VESSEL_NAME"], "imo": str(r["IMO"])} for r in rows if r["VESSEL_NAME"] and r["IMO"] is not None]
    )


def build_payloads(df):
    results = []
    grouped = df.groupby("tenant", sort=False)
    progress = st.progress(0.0, text="Looking up external message IDs...")

    for i, (tenant, group) in enumerate(grouped, 1):
        external_ids, ref_ids, imos, misses = [], [], [], []
        for _, row in group.iterrows():
            imo = str(row["imo"]).strip()
            ref_id = str(row["reference_id"]).strip()
            if not imo or not ref_id:
                continue
            ref_ids.append(ref_id)
            imos.append(imo)
            ext_id = query_external_id(tenant, ref_id, parse_imo(imo))
            if ext_id:
                external_ids.append(ext_id)
            else:
                misses.append(f"{ref_id} / {imo}")

        inner_event = {
            "reports-replay": True,
            "tenant": tenant,
            "reference-ids": external_ids,
            "external-message-flag": True,
        }
        payload_str = json.dumps({"event": json.dumps(inner_event)})

        results.append(
            {
                "tenant": tenant,
                "imos": imos,
                "reference_ids": ref_ids,
                "external_ids": external_ids,
                "misses": misses,
                "payload": payload_str,
            }
        )
        progress.progress(i / len(grouped), text=f"Processed tenant '{tenant}' ({i}/{len(grouped)})")

    progress.empty()
    return results


def render_text_output(results):
    lines = ["=" * 80, "VESLINK OUTBOUND - REPLAY PAYLOAD OUTPUT", "=" * 80, ""]
    for idx, r in enumerate(results, 1):
        lines.append(f"[{idx}] Tenant: {r['tenant']}")
        lines.append(f"    IMOs          : {', '.join(r['imos'])}")
        lines.append(f"    Reference IDs : {', '.join(r['reference_ids'])}")
        lines.append(f"    Ref ID Count  : {len(r['reference_ids'])}")
        lines.append(f"    Payload       : {r['payload']}")
        lines.append("-" * 80)
    lines.append(f"\nTotal Tenants Processed: {len(results)}")
    return "\n".join(lines)


def render_results_section(results, key_prefix):
    st.divider()
    st.subheader(f"Results - {len(results)} tenant(s) processed")

    for r in results:
        matched = len(r["external_ids"])
        total = len(r["reference_ids"])
        with st.expander(f"{r['tenant']}  —  {matched}/{total} matched", expanded=False):
            st.write(f"**IMOs:** {', '.join(r['imos'])}")
            st.write(f"**Reference IDs:** {', '.join(r['reference_ids'])}")
            if r["misses"]:
                st.warning(f"No match for: {', '.join(r['misses'])}")
            st.code(r["payload"], language="json")

    text_output = render_text_output(results)
    csv_out = pd.DataFrame(
        [
            {
                "tenant": r["tenant"],
                "imos": ", ".join(r["imos"]),
                "reference_ids": ", ".join(r["reference_ids"]),
                "ref_id_count": len(r["reference_ids"]),
                "payload": r["payload"],
            }
            for r in results
        ]
    )

    col1, col2 = st.columns(2)
    with col1:
        st.download_button(
            "Download as .txt (table_output.txt format)",
            data=text_output,
            file_name="table_output.txt",
            mime="text/plain",
            key=f"{key_prefix}_download_txt",
        )
    with col2:
        st.download_button(
            "Download as .csv",
            data=csv_out.to_csv(index=False),
            file_name="table_output.csv",
            mime="text/csv",
            key=f"{key_prefix}_download_csv",
        )


# ---------------------------------------------------------------------------
# Module 1: Bulk Upload
# ---------------------------------------------------------------------------

def render_bulk_upload_module():
    st.caption("Bulk upload a CSV or add entries manually, then generate the replay payload grouped by tenant.")

    if "manual_df" not in st.session_state:
        st.session_state.manual_df = pd.DataFrame(columns=MANUAL_COLS)

    tab_csv, tab_manual = st.tabs(["CSV Upload", "Manual Entry"])

    bulk_df = pd.DataFrame(columns=REQUIRED_COLS)
    with tab_csv:
        st.write("Upload a CSV with the same columns as `table_new.csv`: Tenant, IMO, Reference ID.")
        uploaded = st.file_uploader("CSV file", type=["csv"], key="bulk_csv_uploader")
        if uploaded is not None:
            raw_df = pd.read_csv(uploaded, dtype=str)
            raw_df, missing = map_columns(raw_df)
            if missing:
                st.error(f"Could not map required column(s): {missing}. Found headers: {list(raw_df.columns)}")
            else:
                bulk_df = raw_df[REQUIRED_COLS].dropna(how="all")
                st.success(f"Loaded {len(bulk_df)} row(s) from CSV.")
                st.dataframe(bulk_df, use_container_width=True, hide_index=True)

    with tab_manual:
        st.write("Add single entries below. Use the '+' row to append more.")
        edited = st.data_editor(
            st.session_state.manual_df,
            num_rows="dynamic",
            use_container_width=True,
            column_config={
                "Tenant": st.column_config.TextColumn(required=True),
                "IMO": st.column_config.TextColumn(required=True),
                "Reference ID": st.column_config.TextColumn(required=True),
            },
            key="manual_editor",
        )
        st.session_state.manual_df = edited

    manual_df = st.session_state.manual_df.rename(
        columns={"Tenant": "tenant", "IMO": "imo", "Reference ID": "reference_id"}
    )
    manual_df = manual_df.dropna(how="all")
    manual_df = manual_df[manual_df["tenant"].astype(str).str.strip() != ""]

    combined_df = pd.concat([bulk_df, manual_df], ignore_index=True)
    combined_df = combined_df.dropna(how="all")

    st.divider()
    st.subheader(f"Combined input: {len(combined_df)} row(s)")
    if not combined_df.empty:
        st.dataframe(combined_df, use_container_width=True, hide_index=True)

    run = st.button(
        "Run Replay Lookup", type="primary", disabled=combined_df.empty, key="bulk_run_button"
    )

    if run:
        with st.spinner("Querying Snowflake..."):
            st.session_state.bulk_results = build_payloads(combined_df)

    if "bulk_results" in st.session_state:
        render_results_section(st.session_state.bulk_results, key_prefix="bulk")


# ---------------------------------------------------------------------------
# Module 2: Search & Replay
# ---------------------------------------------------------------------------

def render_search_replay_module():
    st.caption(
        "Search reports already ingested by vessel/tenant/time window to find their reference_id(s), "
        "pick which rows to proceed with, then generate the replay payload."
    )

    empty_results = pd.DataFrame(columns=SEARCH_RESULT_COLS + ["Include"])
    if "search_results" not in st.session_state:
        st.session_state.search_results = empty_results

    def on_tenant_change():
        st.session_state.pop("search_vessel", None)
        st.session_state.pop("search_imo", None)

    def on_vessel_change():
        vessel = st.session_state.get("search_vessel")
        if vessel in vessel_to_imo:
            st.session_state["search_imo"] = vessel_to_imo[vessel]

    def on_imo_change():
        imo = st.session_state.get("search_imo")
        if imo in imo_to_vessel:
            st.session_state["search_vessel"] = imo_to_vessel[imo]

    tenants = get_distinct_tenants()

    c1, c2, c3 = st.columns(3)
    tenant_in = c1.selectbox(
        "Tenant",
        options=tenants,
        index=None,
        placeholder="Select tenant...",
        key="search_tenant",
        on_change=on_tenant_change,
    )

    pairs_df = get_vessel_imo_pairs(tenant_in) if tenant_in else pd.DataFrame(columns=["vessel_name", "imo"])
    vessel_options = sorted(pairs_df["vessel_name"].unique().tolist())
    imo_options = sorted(pairs_df["imo"].unique().tolist())
    vessel_to_imo = dict(zip(pairs_df["vessel_name"], pairs_df["imo"]))
    imo_to_vessel = dict(zip(pairs_df["imo"], pairs_df["vessel_name"]))

    vessel_in = c2.selectbox(
        "Vessel Name",
        options=vessel_options,
        index=None,
        placeholder="Select vessel...",
        key="search_vessel",
        on_change=on_vessel_change,
        disabled=not tenant_in,
    )
    imo_in = c3.selectbox(
        "IMO",
        options=imo_options,
        index=None,
        placeholder="Select IMO...",
        key="search_imo",
        on_change=on_imo_change,
        disabled=not tenant_in,
    )

    c4, c5 = st.columns(2)
    start_date = c4.date_input("Start end_time_gmt", value=None, key="search_start")
    end_date = c5.date_input("End end_time_gmt", value=None, key="search_end")

    submitted = st.button("Search", key="search_submit_button")

    if submitted:
        if not (tenant_in and vessel_in and imo_in and start_date and end_date):
            st.error("Tenant, Vessel Name, IMO, Start, and End are all required.")
        elif start_date > end_date:
            st.error("Start date must be on or before End date.")
        else:
            start_dt = datetime.combine(start_date, time.min)
            end_dt = datetime.combine(end_date, time.max)
            with st.spinner("Searching reports..."):
                found = session.sql(
                    SEARCH_QUERY,
                    params=[tenant_in, parse_imo(imo_in), vessel_in, start_dt, end_dt],
                ).to_pandas()
            found.columns = [c.lower() for c in found.columns]
            if found.empty:
                st.warning("No matching reports found for this vessel/imo/tenant/time window.")
            else:
                found["Include"] = True
                st.session_state.search_results = pd.concat(
                    [st.session_state.search_results, found], ignore_index=True
                )
                st.success(f"Found {len(found)} matching report(s).")

    if not st.session_state.search_results.empty:
        st.divider()
        st.subheader(f"Search results: {len(st.session_state.search_results)} row(s)")

        bcol1, bcol2, bcol3 = st.columns([1, 1, 4])
        with bcol1:
            if st.button("Select All", key="search_select_all"):
                st.session_state.search_results["Include"] = True
                st.session_state.pop("search_results_editor", None)
                st.rerun()
        with bcol2:
            if st.button("Clear All", key="search_clear_all"):
                st.session_state.search_results["Include"] = False
                st.session_state.pop("search_results_editor", None)
                st.rerun()
        with bcol3:
            if st.button("Clear Results", key="search_clear_results"):
                st.session_state.search_results = empty_results
                st.session_state.pop("search_results_editor", None)
                st.rerun()

        edited_results = st.data_editor(
            st.session_state.search_results,
            use_container_width=True,
            hide_index=True,
            disabled=SEARCH_RESULT_COLS,
            key="search_results_editor",
        )
        st.session_state.search_results = edited_results

        selected = edited_results[edited_results["Include"] == True]  # noqa: E712
        proceed = st.button(
            f"Proceed with Selected ({len(selected)})",
            type="primary",
            disabled=selected.empty,
            key="search_proceed_button",
        )

        if proceed:
            selected_df = selected[REQUIRED_COLS].copy()
            with st.spinner("Querying Snowflake for external message IDs..."):
                st.session_state.search_run_results = build_payloads(selected_df)

    if "search_run_results" in st.session_state:
        render_results_section(st.session_state.search_run_results, key_prefix="search")


# ---------------------------------------------------------------------------
# Module 3: KPI Dashboard (ONB-2821)
# ---------------------------------------------------------------------------

# NOTE: column layout does not follow what the table names suggest - verified
# via `desc table` against the live tables. veslink_submit holds the
# transform-attempt columns (SUCCESS/FORMSTATUS/FORMERRORS/MESSAGE);
# raw_reports_flattened_bookkeeping holds the submission-ledger columns
# (STATUS/EXTERNAL_MESSAGE_ID/INGESTION_TIME). See module docstring.
BOOKKEEPING_TABLE = "prod_customer_data.vessel_reporting.raw_reports_flattened_bookkeeping"
SUBMIT_TABLE = "prod_customer_data.vessel_reporting.veslink_submit"

# Heuristic: veslink_submit has no dedicated "blocked" flag, so SUCCESS='false'
# rows are split into "blocked" (an intentional business-rule hold - the
# report just isn't ready to submit yet) vs. genuine "failure" (technical/data
# error) by matching MESSAGE against this list. Edit freely; the dashboard's
# classification expander shows exactly which observed messages match so this
# can be corrected without touching the SQL below.
BLOCKED_MESSAGE_PATTERNS = [
    "must have an ETA specified",
    "no longer active in Veslink",
    "cannot be submitted before",
    "cannot be accepted before arrival",
]

_BLOCKED_SQL_OR = " or ".join(f"message ilike '%{p}%'" for p in BLOCKED_MESSAGE_PATTERNS)

FUNNEL_KPI_QUERY = f"""
    select
        date_trunc('{{granularity}}', submitted_date_utc) as period,
        tenant,
        count(*) as total_attempts,
        count_if(lower(success) = 'false') as failed,
        count_if(lower(success) = 'false' and ({_BLOCKED_SQL_OR})) as blocked,
        count_if(lower(success) = 'true') as submitted_ok,
        count_if(lower(success) = 'true' and message = 'Form Submitted with Errors') as submitted_with_errors
    from {SUBMIT_TABLE}
    where submitted_date_utc between ? and ?
      {{tenant_filter}}
    group by 1, 2
    order by 1
"""

SUBMIT_KPI_QUERY = f"""
    with ranked as (
        select
            tenant,
            imo,
            reference_id,
            submitted_date_utc,
            status,
            row_number() over (
                partition by tenant, imo, reference_id order by submitted_date_utc
            ) as version_num,
            count(*) over (partition by tenant, imo, reference_id) as report_version_count
        from {BOOKKEEPING_TABLE}
        where submitted_date_utc between ? and ?
          {{tenant_filter}}
    )
    select
        date_trunc('{{granularity}}', submitted_date_utc) as period,
        tenant,
        count(*) as total_submissions,
        count_if(status ilike 'error:%') as error_submissions,
        count_if(version_num > 1) as resubmission_events,
        count_if(report_version_count > 1 and version_num = 1) as reports_ever_resubmitted
    from ranked
    group by 1, 2
    order by 1
"""

RESUBMISSION_AGE_QUERY = f"""
    select
        tenant,
        imo,
        reference_id,
        count(*) as version_count,
        datediff('day', min(submitted_date_utc), max(submitted_date_utc)) as age_days
    from {BOOKKEEPING_TABLE}
    where submitted_date_utc between ? and ?
      {{tenant_filter}}
    group by tenant, imo, reference_id
    having count(*) > 1
"""

BLOCKED_MESSAGE_BREAKDOWN_QUERY = f"""
    select
        message,
        count(*) as occurrences,
        iff({_BLOCKED_SQL_OR}, 'Blocked', 'Failure') as classification
    from {SUBMIT_TABLE}
    where lower(success) = 'false'
      and submitted_date_utc between ? and ?
      {{tenant_filter}}
    group by message
    order by occurrences desc
    limit 100
"""

# "Currently broken" queries - no CREATE VIEW involved, just a plain CTE
# (a query-time "view" of the data, nothing persisted, nothing written back
# to either table). Each collapses its source table down to one row per
# (tenant, imo, reference_id): whichever attempt has the newest updated_at.
# That's the report's current state. If a report errored once but was
# resubmitted and its newest attempt is clean, it will not show up in the
# queries below - only the newest attempt's outcome counts.
_LATEST_FORM_ATTEMPT_CTE = f"""
    select
        tenant, imo, reference_id, success, formstatus, formerrors, message,
        report_type,
        updated_at as latest_updated_at,
        submitted_date_utc as latest_submitted_date_utc,
        count(*) over (partition by tenant, imo, reference_id) as attempt_count,
        min(submitted_date_utc) over (partition by tenant, imo, reference_id) as first_submitted_date_utc
    from {SUBMIT_TABLE}
    qualify row_number() over (
        partition by tenant, imo, reference_id order by updated_at desc, submitted_date_utc desc
    ) = 1
"""

_LATEST_SUBMISSION_CTE = f"""
    select
        tenant, imo, reference_id, external_message_id,
        status as latest_status,
        updated_at as latest_updated_at,
        submitted_date_utc as latest_submitted_date_utc,
        count(*) over (partition by tenant, imo, reference_id) as attempt_count,
        min(submitted_date_utc) over (partition by tenant, imo, reference_id) as first_submitted_date_utc
    from {BOOKKEEPING_TABLE}
    qualify row_number() over (
        partition by tenant, imo, reference_id order by updated_at desc, submitted_date_utc desc
    ) = 1
"""

CURRENT_FORM_ERRORS_QUERY = f"""
    with latest as ({_LATEST_FORM_ATTEMPT_CTE})
    select
        tenant,
        imo,
        reference_id,
        report_type,
        message,
        -- MESSAGE is only a generic label ('Form Submitted with Errors') for the
        -- "submitted with warning" case - the actual warning text lives in
        -- FORMERRORS (a VARIANT array). For outright failures MESSAGE already
        -- has the real detail and FORMERRORS is empty, so this coalesces to
        -- whichever one actually has content.
        coalesce(nullif(array_to_string(formerrors::array, '; '), ''), message) as error_detail,
        iff(
            lower(success) = 'false' and ({_BLOCKED_SQL_OR}), 'Blocked',
            iff(lower(success) = 'false', 'Failure', 'Submitted with warning')
        ) as classification,
        first_submitted_date_utc,
        latest_updated_at,
        attempt_count,
        (attempt_count > 1) as was_resubmitted
    from latest
    where (
            lower(success) = 'false'
            or (lower(success) = 'true' and message = 'Form Submitted with Errors')
          )
      and latest_updated_at between ? and ?
      {{tenant_filter}}
    order by latest_updated_at desc
    limit 500
"""

CURRENT_SUBMISSION_ERRORS_QUERY = f"""
    with latest as ({_LATEST_SUBMISSION_CTE})
    select
        tenant,
        imo,
        reference_id,
        external_message_id,
        latest_status,
        first_submitted_date_utc,
        latest_updated_at,
        attempt_count,
        (attempt_count > 1) as was_resubmitted
    from latest
    where latest_status ilike 'error:%'
      and latest_updated_at between ? and ?
      {{tenant_filter}}
    order by latest_updated_at desc
    limit 500
"""

KPI_PERIOD_OPTIONS = {"Week": "week", "Month": "month"}


def _tenant_filter_clause(tenants, alias=""):
    prefix = f"{alias}." if alias else ""
    if not tenants:
        return "", []
    placeholders = ", ".join("?" for _ in tenants)
    return f"and {prefix}tenant in ({placeholders})", list(tenants)


@st.cache_data(show_spinner=False)
def get_kpi_tenants():
    rows = session.sql(f"select distinct tenant from {SUBMIT_TABLE} order by tenant").collect()
    return sorted(r["TENANT"] for r in rows if r["TENANT"])


@st.cache_data(show_spinner=False)
def fetch_funnel_kpis(granularity, start_dt, end_dt, tenants):
    clause, tenant_params = _tenant_filter_clause(tenants)
    query = FUNNEL_KPI_QUERY.format(granularity=granularity, tenant_filter=clause)
    df = session.sql(query, params=[start_dt, end_dt] + tenant_params).to_pandas()
    df.columns = [c.lower() for c in df.columns]
    return df


@st.cache_data(show_spinner=False)
def fetch_submit_kpis(granularity, start_dt, end_dt, tenants):
    clause, tenant_params = _tenant_filter_clause(tenants)
    query = SUBMIT_KPI_QUERY.format(granularity=granularity, tenant_filter=clause)
    df = session.sql(query, params=[start_dt, end_dt] + tenant_params).to_pandas()
    df.columns = [c.lower() for c in df.columns]
    return df


@st.cache_data(show_spinner=False)
def fetch_resubmission_ages(start_dt, end_dt, tenants):
    clause, tenant_params = _tenant_filter_clause(tenants)
    query = RESUBMISSION_AGE_QUERY.format(tenant_filter=clause)
    df = session.sql(query, params=[start_dt, end_dt] + tenant_params).to_pandas()
    df.columns = [c.lower() for c in df.columns]
    return df


@st.cache_data(show_spinner=False)
def fetch_blocked_breakdown(start_dt, end_dt, tenants):
    clause, tenant_params = _tenant_filter_clause(tenants)
    query = BLOCKED_MESSAGE_BREAKDOWN_QUERY.format(tenant_filter=clause)
    df = session.sql(query, params=[start_dt, end_dt] + tenant_params).to_pandas()
    df.columns = [c.lower() for c in df.columns]
    return df


@st.cache_data(show_spinner=False)
def fetch_current_form_errors(start_dt, end_dt, tenants):
    clause, tenant_params = _tenant_filter_clause(tenants)
    query = CURRENT_FORM_ERRORS_QUERY.format(tenant_filter=clause)
    df = session.sql(query, params=[start_dt, end_dt] + tenant_params).to_pandas()
    df.columns = [c.lower() for c in df.columns]
    return df


@st.cache_data(show_spinner=False)
def fetch_current_submission_errors(start_dt, end_dt, tenants):
    clause, tenant_params = _tenant_filter_clause(tenants)
    query = CURRENT_SUBMISSION_ERRORS_QUERY.format(tenant_filter=clause)
    df = session.sql(query, params=[start_dt, end_dt] + tenant_params).to_pandas()
    df.columns = [c.lower() for c in df.columns]
    return df


def _pct(numerator, denominator):
    """numerator/denominator as a percentage. Every call site here passes pandas
    Series columns, not scalars - `if denominator:` on a Series raises
    "truth value is ambiguous", hence the Series-safe path below."""
    if pd.api.types.is_scalar(denominator):
        return (numerator / denominator * 100) if denominator else 0.0
    numerator = numerator.astype(float)
    denominator = denominator.astype(float)
    return (numerator / denominator * 100).where(denominator != 0, 0.0)


def _period_metric(container, label, current, previous, is_pct=False, decimals=1):
    if is_pct:
        value_str = f"{current:.{decimals}f}%"
        delta = None if previous is None else f"{current - previous:+.{decimals}f} pp"
    else:
        value_str = f"{current:,.0f}"
        delta = None if previous is None else f"{current - previous:+,.0f}"
    container.metric(label, value_str, delta)


def render_kpi_dashboard_module():
    with st.expander("📖 New here? Start with this (2 min read)"):
        st.markdown(
            """
Every vessel report goes through two steps before it's fully "in" Veslink:

1. **Build the form.** We turn a raw report into the XML Veslink expects. This can be
   **blocked on purpose** — a business rule says it's not ready yet (e.g. the vessel
   isn't active, or a required date is missing) — or it can **genuinely fail**
   (a real bug, bad data, a connection problem).
2. **Send it to Veslink.** If the form built OK, we send it. Veslink can accept it
   cleanly, or accept it while flagging something worth a second look.

If something goes wrong, we often fix it and **send the report again** — that's a
**resubmission**. This dashboard always looks at a report's *most recent* attempt for
the "Needs attention right now" section below, so once a resubmission comes back
clean, that report stops being flagged — it's considered fixed.

**Glossary**
- **Submission** — one attempt to send a report to Veslink.
- **Blocked** — not sent, on purpose (a business rule said "not yet"). Not a bug.
- **Failure** — didn't make it to Veslink for a real reason.
- **Sent, but flagged** — Veslink accepted it, but flagged something.
- **Resubmitted** — the same report (same vessel + reference) was sent more than once.
            """
        )

    f1, f2, f3 = st.columns([1, 1, 2])
    granularity_label = f1.radio(
        "Group by", options=list(KPI_PERIOD_OPTIONS.keys()), horizontal=True, key="kpi_granularity",
        help="Week-over-week or month-over-month comparisons.",
    )
    default_start = datetime.combine((datetime.utcnow() - timedelta(days=90)).date(), time.min)
    default_end = datetime.combine(datetime.utcnow().date(), time.max)
    start_date = f2.date_input("From", value=default_start.date(), key="kpi_start")
    end_date = f2.date_input("To", value=default_end.date(), key="kpi_end")

    all_tenants = get_kpi_tenants()
    tenants_in = f3.multiselect(
        "Tenant(s) — leave empty for all", options=all_tenants, default=[], key="kpi_tenants",
        help="Filters every number, chart, and table on this page.",
    )

    if start_date > end_date:
        st.error("From date must be on or before To date.")
        return

    start_dt = datetime.combine(start_date, time.min)
    end_dt = datetime.combine(end_date, time.max)
    granularity = KPI_PERIOD_OPTIONS[granularity_label]
    tenants_key = tuple(sorted(tenants_in))

    with st.spinner("Querying Snowflake for KPI data..."):
        funnel_df = fetch_funnel_kpis(granularity, start_dt, end_dt, tenants_key)
        submit_df = fetch_submit_kpis(granularity, start_dt, end_dt, tenants_key)
        age_df = fetch_resubmission_ages(start_dt, end_dt, tenants_key)
        form_errors_df = fetch_current_form_errors(start_dt, end_dt, tenants_key)
        submission_errors_df = fetch_current_submission_errors(start_dt, end_dt, tenants_key)

    if funnel_df.empty and submit_df.empty:
        st.warning("No data in the selected date range / tenant filter.")
        return

    funnel_by_period = funnel_df.groupby("period", as_index=False).sum(numeric_only=True).sort_values("period")
    submit_by_period = submit_df.groupby("period", as_index=False).sum(numeric_only=True).sort_values("period")

    funnel_by_period["pct_failures_excl_blocked"] = _pct(
        funnel_by_period["failed"] - funnel_by_period["blocked"], funnel_by_period["total_attempts"]
    )
    funnel_by_period["pct_blocked"] = _pct(funnel_by_period["blocked"], funnel_by_period["total_attempts"])
    submit_by_period["pct_errors_on_submitted"] = _pct(
        submit_by_period["error_submissions"], submit_by_period["total_submissions"]
    )
    submit_by_period["pct_resubmitted"] = _pct(
        submit_by_period["resubmission_events"], submit_by_period["total_submissions"]
    )

    latest_funnel = funnel_by_period.iloc[-1] if not funnel_by_period.empty else None
    prior_funnel = funnel_by_period.iloc[-2] if len(funnel_by_period) > 1 else None
    latest_submit = submit_by_period.iloc[-1] if not submit_by_period.empty else None
    prior_submit = submit_by_period.iloc[-2] if len(submit_by_period) > 1 else None

    open_form_issues = len(form_errors_df)
    open_submission_issues = len(submission_errors_df)
    total_open = open_form_issues + open_submission_issues

    st.divider()
    if total_open == 0:
        st.success("✅ Nothing needs attention right now — no reports are currently stuck in an error state.")
    elif total_open <= 5:
        st.warning(f"⚠️ {total_open} report(s) currently need attention — see \"Needs attention right now\" below.")
    else:
        st.error(f"🔴 {total_open} report(s) currently need attention — see \"Needs attention right now\" below.")

    st.subheader(f"Summary: latest {granularity} vs. previous {granularity}")
    st.caption(
        "These compare full periods (e.g. this week vs. last week) counting every attempt made in "
        "each — so a report that later got fixed still counts toward the period it first had trouble "
        "in. For what's unresolved *today*, see \"Needs attention right now\" further down."
    )

    m1, m2, m3 = st.columns(3)
    if latest_submit is not None:
        _period_metric(
            m1, "📨 Submissions", latest_submit["total_submissions"],
            prior_submit["total_submissions"] if prior_submit is not None else None,
        )
        m1.caption("How many reports we tried to send to Veslink.")
    if latest_funnel is not None:
        _period_metric(
            m2, "❌ Failures (excl. blocked)", latest_funnel["failed"] - latest_funnel["blocked"],
            (prior_funnel["failed"] - prior_funnel["blocked"]) if prior_funnel is not None else None,
        )
        _period_metric(
            m2, "❌ % Failures (excl. blocked)", latest_funnel["pct_failures_excl_blocked"],
            prior_funnel["pct_failures_excl_blocked"] if prior_funnel is not None else None, is_pct=True,
        )
        m2.caption("Didn't make it to Veslink for a real reason — not on purpose.")
    if latest_funnel is not None:
        _period_metric(
            m3, "🚧 Blocked (on purpose)", latest_funnel["blocked"],
            prior_funnel["blocked"] if prior_funnel is not None else None,
        )
        _period_metric(
            m3, "🚧 % Blocked", latest_funnel["pct_blocked"],
            prior_funnel["pct_blocked"] if prior_funnel is not None else None, is_pct=True,
        )
        m3.caption("Held back intentionally (e.g. vessel not active yet). Not a bug.")

    m4, m5, m6 = st.columns(3)
    if latest_submit is not None:
        _period_metric(
            m4, "⚠️ Sent, but flagged", latest_submit["error_submissions"],
            prior_submit["error_submissions"] if prior_submit is not None else None,
        )
        _period_metric(
            m4, "⚠️ % Sent, but flagged", latest_submit["pct_errors_on_submitted"],
            prior_submit["pct_errors_on_submitted"] if prior_submit is not None else None, is_pct=True,
        )
        m4.caption("Veslink accepted these but flagged something worth checking.")
    if latest_submit is not None:
        _period_metric(
            m5, "🔁 Resubmitted", latest_submit["resubmission_events"],
            prior_submit["resubmission_events"] if prior_submit is not None else None,
        )
        _period_metric(
            m5, "🔁 % Resubmitted", latest_submit["pct_resubmitted"],
            prior_submit["pct_resubmitted"] if prior_submit is not None else None, is_pct=True,
        )
        m5.caption("Same report sent again — usually because the first try needed a fix.")
    if not age_df.empty:
        avg_age = age_df["age_days"].mean()
        m6.metric("⏱️ Avg. time to fix & resend", f"{avg_age:.1f} days")
        m6.caption(
            "Average gap between a report's first attempt and its most recent resend, for reports "
            "sent more than once in this range."
        )
    else:
        m6.metric("⏱️ Avg. time to fix & resend", "n/a")
        m6.caption("No reports were resubmitted in this range.")

    st.divider()
    st.subheader("🔴 Needs attention right now")
    st.caption(
        "Reports whose **most recent** attempt still has a problem, as of today. A report that "
        "errored before but was fixed and resubmitted successfully will **not** appear here — only "
        "its latest attempt counts."
    )

    tab_form, tab_submission = st.tabs(
        [f"Form/transform issues ({open_form_issues})", f"Veslink submission errors ({open_submission_issues})"]
    )
    with tab_form:
        if form_errors_df.empty:
            st.success("No open form/transform issues in this range. 🎉")
        else:
            st.dataframe(
                form_errors_df.rename(
                    columns={
                        "tenant": "Tenant",
                        "imo": "IMO",
                        "reference_id": "Reference ID",
                        "report_type": "Report Type",
                        "message": "Status",
                        "error_detail": "Error Message",
                        "classification": "Type",
                        "first_submitted_date_utc": "First Attempted",
                        "latest_updated_at": "Last Updated",
                        "attempt_count": "Attempts",
                        "was_resubmitted": "Was Resubmitted",
                    }
                ),
                use_container_width=True,
                hide_index=True,
            )
            st.download_button(
                "Download this list as .csv",
                data=form_errors_df.to_csv(index=False),
                file_name="veslink_current_form_errors.csv",
                mime="text/csv",
                key="kpi_download_form_errors",
            )
    with tab_submission:
        if submission_errors_df.empty:
            st.success("No open Veslink submission errors in this range. 🎉")
        else:
            st.dataframe(
                submission_errors_df.rename(
                    columns={
                        "tenant": "Tenant",
                        "imo": "IMO",
                        "reference_id": "Reference ID",
                        "external_message_id": "External Message ID",
                        "latest_status": "Latest Status",
                        "first_submitted_date_utc": "First Attempted",
                        "latest_updated_at": "Last Updated",
                        "attempt_count": "Attempts",
                        "was_resubmitted": "Was Resubmitted",
                    }
                ),
                use_container_width=True,
                hide_index=True,
            )
            st.download_button(
                "Download this list as .csv",
                data=submission_errors_df.to_csv(index=False),
                file_name="veslink_current_submission_errors.csv",
                mime="text/csv",
                key="kpi_download_submission_errors",
            )

    st.divider()
    st.subheader("📈 Activity over time (history)")
    st.caption("How much happened in each period — this is historical activity, not current status.")

    t1, t2 = st.tabs(["Volume & failures", "Rates (%)"])
    with t1:
        vol_df = funnel_by_period.merge(submit_by_period, on="period", how="outer").sort_values("period")
        chart_df = vol_df.set_index("period")[
            [c for c in ["total_submissions", "failed", "blocked", "error_submissions", "resubmission_events"] if c in vol_df.columns]
        ]
        st.bar_chart(chart_df)
    with t2:
        rate_df = funnel_by_period.merge(submit_by_period, on="period", how="outer").sort_values("period")
        rate_chart_df = rate_df.set_index("period")[
            [c for c in ["pct_failures_excl_blocked", "pct_blocked", "pct_errors_on_submitted", "pct_resubmitted"] if c in rate_df.columns]
        ]
        st.line_chart(rate_chart_df)

    st.divider()
    with st.expander("🔍 Full detail by period & tenant (for digging in further)"):
        detail_df = funnel_df.merge(submit_df, on=["period", "tenant"], how="outer").sort_values(["period", "tenant"])
        detail_df["pct_failures_excl_blocked"] = _pct(detail_df["failed"] - detail_df["blocked"], detail_df["total_attempts"])
        detail_df["pct_blocked"] = _pct(detail_df["blocked"], detail_df["total_attempts"])
        detail_df["pct_errors_on_submitted"] = _pct(detail_df["error_submissions"], detail_df["total_submissions"])
        detail_df["pct_resubmitted"] = _pct(detail_df["resubmission_events"], detail_df["total_submissions"])
        st.dataframe(detail_df, use_container_width=True, hide_index=True)
        st.download_button(
            "Download detail as .csv",
            data=detail_df.to_csv(index=False),
            file_name="veslink_outbound_kpis.csv",
            mime="text/csv",
            key="kpi_download_csv",
        )

    with st.expander("⚙️ How \"Blocked\" vs \"Failure\" is decided (for admins)"):
        st.write(
            "Failure messages are matched against `BLOCKED_MESSAGE_PATTERNS` at the top of this file. "
            "Everything not matched here counts as a genuine Failure."
        )
        st.code("\n".join(BLOCKED_MESSAGE_PATTERNS), language="text")
        with st.spinner("Loading observed failure messages..."):
            breakdown_df = fetch_blocked_breakdown(start_dt, end_dt, tenants_key)
        st.dataframe(breakdown_df, use_container_width=True, hide_index=True)


# ---------------------------------------------------------------------------
# App entry point
# ---------------------------------------------------------------------------

st.title("Veslink Outbound - Dashboard")

module_bulk, module_search, module_kpi = st.tabs(["Bulk Upload", "Search & Replay", "KPI Dashboard"])

with module_bulk:
    render_bulk_upload_module()

with module_search:
    render_search_replay_module()

with module_kpi:
    render_kpi_dashboard_module()
