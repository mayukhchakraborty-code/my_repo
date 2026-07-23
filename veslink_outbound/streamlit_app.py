"""
Veslink Outbound - Replay Payload Generator (Snowsight Streamlit App)

Two modules:
  1. Bulk Upload  - Tenant/IMO/Reference ID rows via CSV upload (same format
     as table_new.csv) or manual entry, looked up against
     VESSEL_REPORTING_RAW_REPORTS_FLATTENED and turned into the replay JSON
     payload grouped by tenant (same logic as group_by_tenant_dag.py).
  2. Search & Replay - search prod_access.mda_reports.reports by vessel_name/
     imo/tenant/end_time_gmt window to find reference_id(s) already ingested,
     pick which rows to proceed with, then run them through the same
     payload pipeline as Bulk Upload.
"""

import json
from datetime import datetime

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
    select vessel_name, imo, tenant, end_time_gmt, reference_id
    from prod_access.mda_reports.reports
    where tenant = ?
      and imo = ?
      and vessel_name = ?
      and end_time_gmt between ? and ?
    order by end_time_gmt desc
"""

DATETIME_FORMAT = "%Y-%m-%d %H:%M:%S"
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


def parse_datetime(label, value):
    value = value.strip()
    try:
        return datetime.strptime(value, DATETIME_FORMAT)
    except ValueError:
        st.error(f"Invalid {label}: '{value}'. Expected format: {DATETIME_FORMAT} (e.g. 2026-02-10 00:00:00)")
        return None


@st.cache_data(show_spinner=False)
def query_external_id(tenant, reference_id, imo):
    rows = session.sql(EXTERNAL_ID_QUERY, params=[tenant, reference_id, imo]).collect()
    if rows and rows[0]["EXTERNAL_MESSAGE_ID"] is not None:
        return str(rows[0]["EXTERNAL_MESSAGE_ID"])
    return None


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

    with st.form("search_form"):
        c1, c2, c3 = st.columns(3)
        tenant_in = c1.text_input("Tenant")
        vessel_in = c2.text_input("Vessel Name")
        imo_in = c3.text_input("IMO")

        c4, c5 = st.columns(2)
        start_in = c4.text_input("Start end_time_gmt", placeholder="YYYY-MM-DD HH:MM:SS")
        end_in = c5.text_input("End end_time_gmt", placeholder="YYYY-MM-DD HH:MM:SS")

        submitted = st.form_submit_button("Search")

    if submitted:
        if not (tenant_in.strip() and vessel_in.strip() and imo_in.strip() and start_in.strip() and end_in.strip()):
            st.error("Tenant, Vessel Name, IMO, Start, and End are all required.")
        else:
            start_dt = parse_datetime("Start end_time_gmt", start_in)
            end_dt = parse_datetime("End end_time_gmt", end_in)
            if start_dt and end_dt:
                with st.spinner("Searching reports..."):
                    found = session.sql(
                        SEARCH_QUERY,
                        params=[tenant_in.strip(), parse_imo(imo_in), vessel_in.strip(), start_dt, end_dt],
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
# App entry point
# ---------------------------------------------------------------------------

st.title("Veslink Outbound - Replay Payload Generator")

module_bulk, module_search = st.tabs(["Bulk Upload", "Search & Replay"])

with module_bulk:
    render_bulk_upload_module()

with module_search:
    render_search_replay_module()
