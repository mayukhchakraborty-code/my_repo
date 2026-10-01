"""
Veslink Outbound - Replay Payload Generator (Snowsight Streamlit App) — v2

Changes vs. streamlit_app.py:
  1. Search & Replay results now also surface `report_type` from
     prod_access.mda_reports.reports.
  2. Tenant "maersk-tanker" is queried against prod_access.mda_reports.reports
     (and expressed in the outbound replay payload) as "mt".
  3. ZeroNorth-themed styling (deep teal/navy + green gradient, per
     veslink_outbound/Design.pdf).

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
from datetime import datetime, time

import pandas as pd
import streamlit as st
from snowflake.snowpark.context import get_active_session

st.set_page_config(page_title="Veslink Outbound Replay Tool", page_icon="🚢", layout="wide")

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
            --zn-text: #0a2530;
            --zn-label: #12706b;
        }

        .stApp {
            background: linear-gradient(180deg, var(--zn-mint-soft) 0%, var(--zn-mint) 100%);
        }

        .block-container { padding-top: 1.5rem; }

        h1, h2, h3 {
            font-weight: 800;
            color: var(--zn-navy-deep);
            letter-spacing: -0.01em;
        }

        /* Hero title banner */
        .zn-hero {
            background: linear-gradient(120deg, var(--zn-navy) 0%, var(--zn-teal) 55%, var(--zn-green) 100%);
            border-radius: 1rem;
            padding: 1.75rem 2rem;
            margin-bottom: 1.5rem;
            box-shadow: 0 8px 24px rgba(10, 37, 48, 0.18);
        }
        .zn-hero h1 {
            color: #ffffff;
            margin: 0;
            font-size: 2rem;
        }
        .zn-hero p {
            color: #d7f0e8;
            margin: 0.35rem 0 0 0;
            font-size: 0.95rem;
        }
        .zn-eyebrow {
            text-transform: uppercase;
            letter-spacing: 0.12em;
            font-size: 0.72rem;
            font-weight: 700;
            color: var(--zn-label);
            margin-bottom: 0.15rem;
        }

        div[data-testid="stMetric"] {
            background: var(--zn-card);
            border: 1px solid rgba(18, 88, 107, 0.15);
            border-left: 4px solid var(--zn-green);
            border-radius: 0.75rem;
            padding: 0.9rem 1.1rem;
            box-shadow: 0 2px 10px rgba(10, 37, 48, 0.06);
        }

        .stTabs [data-baseweb="tab-list"] {
            gap: 0.35rem;
            background: var(--zn-card-alt);
            border-radius: 0.75rem;
            padding: 0.35rem;
            border: 1px solid rgba(18, 88, 107, 0.12);
        }
        .stTabs [data-baseweb="tab-highlight"] { display: none; }
        .stTabs [data-baseweb="tab-border"] { display: none; }
        .stTabs [data-baseweb="tab"] {
            font-weight: 700;
            font-size: 0.95rem;
            color: #5b7178;
            border-radius: 0.5rem;
            padding: 0.5rem 1.1rem;
            background: transparent;
            transition: background 0.15s ease, color 0.15s ease;
        }
        .stTabs [data-baseweb="tab"]:hover {
            color: var(--zn-teal);
            background: rgba(18, 88, 107, 0.08);
        }
        .stTabs [aria-selected="true"] {
            background: linear-gradient(120deg, var(--zn-teal) 0%, var(--zn-green) 100%) !important;
            color: #ffffff !important;
            box-shadow: 0 2px 8px rgba(10, 37, 48, 0.18);
        }
        .stTabs [aria-selected="true"]:hover { color: #ffffff; }
        .stTabs [data-baseweb="tab-panel"] {
            padding-top: 1.25rem;
        }

        div[data-testid="stExpander"] {
            border-radius: 0.75rem;
            border: 1px solid rgba(18, 88, 107, 0.15);
            background: var(--zn-card);
        }

        .stButton > button, .stDownloadButton > button {
            border-radius: 0.6rem;
            font-weight: 700;
            border: none;
        }
        .stButton > button[kind="primary"], .stDownloadButton > button[kind="primary"] {
            background: linear-gradient(120deg, var(--zn-teal) 0%, var(--zn-green) 100%);
            color: #ffffff;
        }

        div[data-testid="stDataFrame"], div[data-testid="stDataEditor"] {
            border-radius: 0.75rem;
            overflow: hidden;
            border: 1px solid rgba(18, 88, 107, 0.15);
        }
    </style>
    """,
    unsafe_allow_html=True,
)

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
    select vessel_name, imo, customer_name as tenant, period_end_gmt as end_time_gmt,
           source_id as reference_id, report_type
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
SEARCH_RESULT_COLS = ["tenant", "vessel_name", "imo", "end_time_gmt", "reference_id", "report_type"]

# prod_access.mda_reports.reports.customer_name already stores this tenant's
# real name ("maersk-tankers") natively, so no alias is needed to search it.

# Tenants whose display name in the outbound tag payload differs from the
# tenant name used for lookups in Snowflake.
PAYLOAD_TENANT_OVERRIDES = {"cmbtech": "cmbtech-zn", "maersk-tankers": "mt"}

# Tenants whose display name differs from the `tenant` value stored in
# prod_customer_data.veson_outbound.VESSEL_REPORTING_RAW_REPORTS_FLATTENED.
FLATTENED_TENANT_ALIASES = {"maersk-tankers": "mt"}


def resolve_flattened_tenant(tenant):
    """Map a display tenant to the tenant value used in VESSEL_REPORTING_RAW_REPORTS_FLATTENED."""
    return FLATTENED_TENANT_ALIASES.get(str(tenant).strip().lower(), tenant)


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
            ext_id = query_external_id(resolve_flattened_tenant(tenant), ref_id, parse_imo(imo))
            if ext_id:
                external_ids.append(ext_id)
            else:
                misses.append(f"{ref_id} / {imo}")

        payload_tenant = PAYLOAD_TENANT_OVERRIDES.get(str(tenant).strip().lower(), tenant)
        inner_event = {
            "reports-replay": True,
            "tenant": payload_tenant,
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
    st.subheader(f"📦 Results — {len(results)} tenant(s) processed")

    total_refs = sum(len(r["reference_ids"]) for r in results)
    total_matched = sum(len(r["external_ids"]) for r in results)
    m1, m2, m3 = st.columns(3)
    m1.metric("Tenants", len(results))
    m2.metric("Reference IDs", total_refs)
    m3.metric("Matched", total_matched, delta=f"-{total_refs - total_matched} unmatched" if total_refs > total_matched else None)

    for r in results:
        matched = len(r["external_ids"])
        total = len(r["reference_ids"])
        status_icon = "✅" if total and matched == total else ("⚠️" if matched else "❌")
        with st.expander(f"{status_icon} {r['tenant']}  —  {matched}/{total} matched", expanded=False):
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
            "⬇️ Download as .txt (table_output.txt format)",
            data=text_output,
            file_name="table_output.txt",
            mime="text/plain",
            key=f"{key_prefix}_download_txt",
            use_container_width=True,
        )
    with col2:
        st.download_button(
            "⬇️ Download as .csv",
            data=csv_out.to_csv(index=False),
            file_name="table_output.csv",
            mime="text/csv",
            key=f"{key_prefix}_download_csv",
            use_container_width=True,
        )


# ---------------------------------------------------------------------------
# Module 1: Bulk Upload
# ---------------------------------------------------------------------------

def render_bulk_upload_module():
    st.caption("📤 Bulk upload a CSV or add entries manually, then generate the replay payload grouped by tenant.")

    if "manual_df" not in st.session_state:
        st.session_state.manual_df = pd.DataFrame(columns=MANUAL_COLS)

    tab_csv, tab_manual = st.tabs(["📄 CSV Upload", "✍️ Manual Entry"])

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
                st.success(f"✅ Loaded {len(bulk_df)} row(s) from CSV.")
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
    st.subheader(f"🧾 Combined input: {len(combined_df)} row(s)")
    if not combined_df.empty:
        st.dataframe(combined_df, use_container_width=True, hide_index=True)

    run = st.button(
        "▶️ Run Replay Lookup", type="primary", disabled=combined_df.empty, key="bulk_run_button", use_container_width=True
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
        "🔍 Search reports already ingested by vessel/tenant/time window to find their reference_id(s), "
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

    submitted = st.button("🔍 Search", type="primary", key="search_submit_button")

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
                st.success(f"✅ Found {len(found)} matching report(s).")

    if not st.session_state.search_results.empty:
        st.divider()
        st.subheader(f"📋 Search results: {len(st.session_state.search_results)} row(s)")

        bcol1, bcol2, bcol3 = st.columns([1, 1, 4])
        with bcol1:
            if st.button("☑️ Select All", key="search_select_all"):
                st.session_state.search_results["Include"] = True
                st.session_state.pop("search_results_editor", None)
                st.rerun()
        with bcol2:
            if st.button("⬜ Clear All", key="search_clear_all"):
                st.session_state.search_results["Include"] = False
                st.session_state.pop("search_results_editor", None)
                st.rerun()
        with bcol3:
            if st.button("🗑️ Clear Results", key="search_clear_results"):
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
            f"▶️ Proceed with Selected ({len(selected)})",
            type="primary",
            disabled=selected.empty,
            key="search_proceed_button",
            use_container_width=True,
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

st.markdown(
    """
    <div class="zn-hero">
        <div class="zn-eyebrow">Veslink Outbound</div>
        <h1>🚢 Replay Payload Generator</h1>
        <p>Generate and replay outbound tag payloads for vessel reporting data, grouped by tenant.</p>
    </div>
    """,
    unsafe_allow_html=True,
)

module_bulk, module_search = st.tabs(["📤 Bulk Upload", "🔍 Search & Replay"])

with module_bulk:
    render_bulk_upload_module()

with module_search:
    render_search_replay_module()
