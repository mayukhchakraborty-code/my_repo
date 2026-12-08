"""
Veslink Outbound KPIs - single-file Streamlit in Snowflake (Snowsight) app.
Paste this one file as the app's main file; nothing else is required.

Needs only what Snowsight pre-installs (streamlit, pandas, snowpark). Optional:
  openpyxl                 -> "Download report" (.xlsx)
  reportlab, matplotlib    -> PDF format of the tenant report
The tenant report's Word (.docx) format needs nothing extra (zipfile + Pillow, which ships
with Streamlit).
Add them to pyproject.toml (container runtime) or the Packages menu (warehouse runtime);
without them the app runs and those two buttons show a note instead.

Read-only: every query is a SELECT on PROD_CUSTOMER_DATA.
Generated from veslink_kpi_dashboard/app (pages/11_KPI_Dashboard.py, utils/kpi_utils.py,
utils/pdf_report.py). The Google Sheet push button is left out (no internet from Snowsight).
"""
import os

os.environ.setdefault("MPLCONFIGDIR", "/tmp")  # matplotlib needs a writable cache dir

import datetime as dt
import io
import re

import pandas as pd
import streamlit as st

try:
    import openpyxl  # noqa: F401
    HAS_XLSX = True
except ImportError:
    HAS_XLSX = False



# =====================================================================================
# Snowflake access (active Snowpark session)
# =====================================================================================

_PARAM = re.compile(r"%\((\w+)\)s")


def get_session():
    from snowflake.snowpark.context import get_active_session

    return get_active_session()


def _to_qmark(query, params):
    values = []

    def repl(m):
        v = params[m.group(1)]
        if isinstance(v, (dt.date, dt.datetime)):
            v = v.isoformat()
        values.append(v)
        return "?"

    query = _PARAM.sub(repl, query).replace("%%", "%")
    return query, values


def run_query(query: str, params=None, **kwargs) -> pd.DataFrame:
    if kwargs:
        params = dict(params or {})
        params.update(kwargs)
    session = get_session()
    if params:
        query, values = _to_qmark(query, params)
        return session.sql(query, params=values).to_pandas()
    return session.sql(query).to_pandas()

# =====================================================================================
# KPI logic (from utils/kpi_utils.py)
# =====================================================================================

SCHEMA = "vessel_reporting"

# Error-log types that are intentional guards, not failures.
BLOCKED_ERROR_TYPES = ("Duplicate report", "Zero ROB")
FAILURE_ERROR_TYPE = "transformation"

KPI_DEFINITIONS = """
| KPI | Definition | Source |
|---|---|---|
| **Received** | Reports picked up by the outbound transformer | `raw_reports_flattened_bookkeeping` |
| **Submissions** | Every submission attempt to Veslink (success or not) | `veslink_submit` |
| **Successful** | Submissions with `success = true` | `veslink_submit` |
| **Failures** | Veslink rejections (`success = false`) **+** transformation errors. Blocked reports are **not** failures | `veslink_submit`, `veson_outbound_internal_error_logs` (`error_type = 'transformation'`) |
| **Failure %** | Failures ÷ (Submissions + transformation errors) | |
| **Errors on successful** | Successful submissions where Veslink still returned form errors (`formerrors` not empty), e.g. *"Form cannot be accepted before arrival at port."* | `veslink_submit` |
| **Errors on successful %** | Errors on successful ÷ Successful | |
| **Blocked** | Reports intentionally stopped before Veslink: `Duplicate report` (same hash already submitted) and `Zero ROB` (all fuel ROB zero) | `veson_outbound_internal_error_logs` |
| **Blocked %** | Blocked ÷ (Submissions + transformation errors + Blocked) | |
| **Resubmitted reports** | Reports (same IMO + reference_id) submitted 2 or more times. Counted in the period of their **latest** submission | `veslink_submit` |
| **Resubmitted %** | Resubmitted reports ÷ distinct reports in the period | |
| **Avg / median age of resubmitted report** | Latest submission date − first submission date, per resubmitted report; average and median shown. The average is pulled up by old reports being resent (backfills), so check the median and the ">30 days old %" too | `veslink_submit` |

Dates use `submitted_date_utc`, like the Success and Error dashboards. Rows dated in the future are excluded.
"""


def load_kpi_daily_q(run_query, database, schema=SCHEMA):
    """
    One row per day x tenant with the counts every KPI is built from.
    Resubmission versions and ages are worked out over the full history,
    so a report first sent before the selected range is still counted correctly.
    """

    fetch_query = f"""
    with submit as (
        select tenant, imo, reference_id, submitted_date_utc, success, formerrors,
               row_number() over (partition by imo, reference_id
                                  order by submitted_date_utc, updated_at)  as version,
               count(*)                over (partition by imo, reference_id) as n_versions,
               min(submitted_date_utc) over (partition by imo, reference_id) as first_submitted,
               max(submitted_date_utc) over (partition by imo, reference_id) as last_submitted
        from {database}.{schema}.veslink_submit
        where submitted_date_utc <= current_timestamp()
    ),
    submit_daily as (
        select submitted_date_utc::date as day, tenant,
               count(*)                                                     as submissions,
               count_if(success = 'true')                                   as successful,
               count_if(success = 'false')                                  as failed_submissions,
               count_if(success = 'true' and array_size(formerrors) > 0)    as success_with_errors
        from submit
        group by 1, 2
    ),
    report_daily as (   -- one row per report, in the day of its latest submission
        select last_submitted::date as day, tenant,
               count(*)                                                     as reports,
               count_if(n_versions > 1)                                     as resubmitted_reports,
               sum(iff(n_versions > 1,
                       datediff('second', first_submitted, last_submitted) / 3600, 0))
                                                                            as resubmit_age_hours_sum
        from submit
        where version = n_versions
        group by 1, 2
    ),
    error_daily as (
        select submitted_date_utc::date as day, tenant,
               count_if(error_type = 'transformation')                as transformation_failures,
               count_if(error_type = 'Duplicate report')                    as blocked_duplicate,
               count_if(error_type = 'Zero ROB')                            as blocked_zero_rob
        from {database}.{schema}.veson_outbound_internal_error_logs
        where submitted_date_utc <= current_timestamp()
        group by 1, 2
    ),
    received_daily as (
        select submitted_date_utc::date as day, tenant, count(*) as received
        from {database}.{schema}.raw_reports_flattened_bookkeeping
        where submitted_date_utc <= current_timestamp()
        group by 1, 2
    ),
    keys as (
        select day, tenant from submit_daily
        union select day, tenant from report_daily
        union select day, tenant from error_daily
        union select day, tenant from received_daily
    )
    select k.day, k.tenant,
           coalesce(r.received, 0)                  as received,
           coalesce(s.submissions, 0)               as submissions,
           coalesce(s.successful, 0)                as successful,
           coalesce(s.failed_submissions, 0)        as failed_submissions,
           coalesce(s.success_with_errors, 0)       as success_with_errors,
           coalesce(e.transformation_failures, 0)   as transformation_failures,
           coalesce(e.blocked_duplicate, 0)         as blocked_duplicate,
           coalesce(e.blocked_zero_rob, 0)          as blocked_zero_rob,
           coalesce(p.reports, 0)                   as reports,
           coalesce(p.resubmitted_reports, 0)       as resubmitted_reports,
           coalesce(p.resubmit_age_hours_sum, 0)    as resubmit_age_hours_sum
    from keys k
    left join submit_daily   s on s.day = k.day and s.tenant = k.tenant
    left join report_daily   p on p.day = k.day and p.tenant = k.tenant
    left join error_daily    e on e.day = k.day and e.tenant = k.tenant
    left join received_daily r on r.day = k.day and r.tenant = k.tenant
    """
    df = run_query(fetch_query)
    df["DAY"] = pd.to_datetime(df["DAY"])
    num_cols = [c for c in df.columns if c not in ("DAY", "TENANT")]
    df[num_cols] = df[num_cols].apply(pd.to_numeric).fillna(0)
    return df



def load_resubmitted_reports_q(run_query, database, schema=SCHEMA):
    """
    One row per resubmitted report (same IMO + reference_id submitted 2+ times):
    its latest submission date and its age (latest - first submission).
    Used for the average and median age, which can't be added up from daily totals.
    """

    fetch_query = f"""
    select max(tenant)                                                      as tenant,
           imo, reference_id,
           count(*)                                                         as versions,
           min(submitted_date_utc)                                          as first_submitted,
           max(submitted_date_utc)                                          as last_submitted,
           datediff('second', min(submitted_date_utc), max(submitted_date_utc)) / 86400
                                                                            as age_days
    from {database}.{schema}.veslink_submit
    where submitted_date_utc <= current_timestamp()
    group by imo, reference_id
    having count(*) > 1
    """
    df = run_query(fetch_query)
    df["DAY"] = pd.to_datetime(df["LAST_SUBMITTED"].astype(str).str[:10])
    df["AGE_DAYS"] = pd.to_numeric(df["AGE_DAYS"])
    return df



def add_period(df, granularity):
    df = df.copy()
    if granularity == "Week":
        df["PERIOD"] = df["DAY"].dt.to_period("W-SUN").dt.start_time
    elif granularity == "Month":
        df["PERIOD"] = df["DAY"].dt.to_period("M").dt.start_time
    else:  # whole range as one period
        df["PERIOD"] = pd.Timestamp("2000-01-01")
    return df


def build_kpis(df, granularity, resub=None):
    """
    Roll the daily counts up to week or month and work out the KPIs.
    resub (one row per resubmitted report) gives the average / median age.
    """

    df = add_period(df, granularity)
    g = df.groupby("PERIOD", as_index=False).sum(numeric_only=True)

    if resub is not None and not resub.empty:
        r = add_period(resub, granularity)
        age = r.groupby("PERIOD")["AGE_DAYS"].agg(
            AGE_MEAN="mean",
            AGE_MEDIAN="median",
            AGE_OVER_30D=lambda s: (s > 30).mean() * 100,
        )
        g = g.merge(age, left_on="PERIOD", right_index=True, how="left")
    else:
        g["AGE_MEAN"] = g["RESUBMIT_AGE_HOURS_SUM"] / g["RESUBMITTED_REPORTS"].where(
            g["RESUBMITTED_REPORTS"] != 0
        ) / 24
        g["AGE_MEDIAN"] = float("nan")
        g["AGE_OVER_30D"] = float("nan")

    def pct(a, b):
        return (a / b.where(b != 0) * 100).round(2).fillna(0)

    g["FAILURES"] = g["FAILED_SUBMISSIONS"] + g["TRANSFORMATION_FAILURES"]
    g["BLOCKED"] = g["BLOCKED_DUPLICATE"] + g["BLOCKED_ZERO_ROB"]
    attempted = g["SUBMISSIONS"] + g["TRANSFORMATION_FAILURES"]

    kpi = pd.DataFrame(
        {
            "Period": g["PERIOD"].dt.strftime(
                "Week of %Y-%m-%d" if granularity == "Week" else "%Y-%m"
            ),
            "Received": g["RECEIVED"].astype(int),
            "Submissions": g["SUBMISSIONS"].astype(int),
            "Successful": g["SUCCESSFUL"].astype(int),
            "Failures": g["FAILURES"].astype(int),
            "Failure %": pct(g["FAILURES"], attempted),
            "Errors on successful": g["SUCCESS_WITH_ERRORS"].astype(int),
            "Errors on successful %": pct(g["SUCCESS_WITH_ERRORS"], g["SUCCESSFUL"]),
            "Blocked": g["BLOCKED"].astype(int),
            "Blocked %": pct(g["BLOCKED"], attempted + g["BLOCKED"]),
            "Resubmitted reports": g["RESUBMITTED_REPORTS"].astype(int),
            "Resubmitted %": pct(g["RESUBMITTED_REPORTS"], g["REPORTS"]),
            "Avg age of resubmitted (days)": g["AGE_MEAN"].round(2).fillna(0),
            "Median age of resubmitted (days)": g["AGE_MEDIAN"].round(2),
            "Resubmitted >30 days old %": g["AGE_OVER_30D"].round(2),
            # breakdown columns
            "Failed submissions (Veslink)": g["FAILED_SUBMISSIONS"].astype(int),
            "Transformation errors": g["TRANSFORMATION_FAILURES"].astype(int),
            "Blocked: duplicate": g["BLOCKED_DUPLICATE"].astype(int),
            "Blocked: zero ROB": g["BLOCKED_ZERO_ROB"].astype(int),
            "Distinct reports": g["REPORTS"].astype(int),
        }
    )
    return kpi



# ---------------------------------------------------------------------------
# Report: same numbers for the "Download report" button and the Google Sheet
# ---------------------------------------------------------------------------

# Column order used in the sheet. Values come from build_kpis(); "formula" columns
# are written as formulas over the count cells so readers can trace them.
REPORT_COLUMNS = [
    # (header, kpi column or None, formula template using {r} for the row)
    ("Submissions", "Submissions", None),
    ("Successful", "Successful", None),
    ("Failed submissions (Veslink)", "Failed submissions (Veslink)", None),
    ("Transformation errors", "Transformation errors", None),
    ("Failures", None, "=D{r}+E{r}"),
    ("Failure %", None, "=IFERROR(F{r}/(B{r}+E{r}),0)"),
    ("Errors on successful", "Errors on successful", None),
    ("Errors on successful %", None, "=IFERROR(H{r}/C{r},0)"),
    ("Blocked: duplicate", "Blocked: duplicate", None),
    ("Blocked: zero ROB", "Blocked: zero ROB", None),
    ("Blocked", None, "=J{r}+K{r}"),
    ("Blocked %", None, "=IFERROR(L{r}/(B{r}+E{r}+L{r}),0)"),
    ("Distinct reports", "Distinct reports", None),
    ("Resubmitted reports", "Resubmitted reports", None),
    ("Resubmitted %", None, "=IFERROR(O{r}/N{r},0)"),
    ("Avg age of resubmitted (days)", "Avg age of resubmitted (days)", None),
    ("Median age of resubmitted (days)", "Median age of resubmitted (days)", None),
    ("Resubmitted >30 days old %", "Resubmitted >30 days old %", None),
]
PERCENT_HEADERS = {
    "Failure %",
    "Errors on successful %",
    "Blocked %",
    "Resubmitted %",
    "Resubmitted >30 days old %",
}
DAYS_HEADERS = {"Avg age of resubmitted (days)", "Median age of resubmitted (days)"}


def _fmt_day(d):
    return f"{d.day} {d.strftime('%b %Y')}"


def build_report_tables(daily, resub, today=None, months=12, weeks=12):
    """
    Month-to-month (last `months` months), week-to-week (last `weeks` weeks, Monday
    to Sunday) and per-tenant (last complete month) tables, all from build_kpis().
    Period labels follow the tracker sheet's style; an unfinished period says "(so far)".
    """

    today = pd.Timestamp(today or dt.date.today())
    month_start = (today - pd.offsets.MonthBegin(1)) if today.day != 1 else today
    month_start = month_start.normalize() - pd.DateOffset(months=months - 1)
    week_start = (today - pd.Timedelta(days=today.weekday())).normalize() - pd.Timedelta(
        weeks=weeks - 1
    )

    def window(df, start):
        return df[(df["DAY"] >= start) & (df["DAY"] <= today)]

    monthly = build_kpis(window(daily, month_start), "Month", window(resub, month_start))
    monthly["Period"] = [
        pd.Timestamp(p + "-01").strftime("%b %Y")
        + (" (so far)" if pd.Timestamp(p + "-01").to_period("M") == today.to_period("M") else "")
        for p in monthly["Period"]
    ]

    weekly = build_kpis(window(daily, week_start), "Week", window(resub, week_start))
    labels = []
    for p in weekly["Period"]:
        start = pd.Timestamp(p.replace("Week of ", ""))
        end = start + pd.Timedelta(days=6)
        iso = start.isocalendar()
        label = f"Week {iso.week}, {iso.year} ({_fmt_day(start)} to {_fmt_day(end)})"
        if end.normalize() >= today.normalize():
            label += " (so far)"
        labels.append(label)
    weekly["Period"] = labels

    last_month_end = today.normalize().replace(day=1) - pd.Timedelta(days=1)
    last_month_start = last_month_end.replace(day=1)
    d = daily[(daily["DAY"] >= last_month_start) & (daily["DAY"] <= last_month_end)]
    r = resub[(resub["DAY"] >= last_month_start) & (resub["DAY"] <= last_month_end)]
    rows = []
    for tenant, tdf in d.groupby("TENANT"):
        one = build_kpis(tdf, "All", r[r["TENANT"] == tenant])
        if not one.empty:
            row = one.iloc[0].to_dict()
            row["Period"] = tenant
            rows.append(row)
    tenants = (
        pd.DataFrame(rows).sort_values("Submissions", ascending=False)
        if rows
        else monthly.iloc[0:0]
    )

    return {
        "monthly": monthly,
        "weekly": weekly,
        "tenants": tenants,
        "tenant_month": last_month_start.strftime("%b %Y"),
    }


def _cell(v):
    if v is None or (isinstance(v, float) and pd.isna(v)):
        return ""
    if hasattr(v, "item"):
        v = v.item()
    return v


def build_sheet_values(tables, updated_at):
    """
    Rows for the live Google Sheet tab. Labels that Sheets would turn into dates are
    written with a leading apostrophe. Returns (rows, sections), where sections lists
    (header_row_index, first_data_row_index, last_data_row_index) as 0-based indexes
    so the caller can apply formatting.
    """

    rows = [
        ["Veslink outbound KPIs"],
        [
            "Source: Veslink KPI dashboard (veslink_submit, raw_reports_flattened_bookkeeping, "
            "veson_outbound_internal_error_logs). Dates in UTC. Failures don't include blocked reports. "
            f"Updated {updated_at:%d %b %Y %H:%M} UTC."
        ],
        [],
    ]
    sections = []

    def add_section(title, first_header, df, pct_from_kpi=True):
        rows.append([title])
        header_idx = len(rows)
        rows.append([first_header] + [h for h, _, _ in REPORT_COLUMNS])
        first = len(rows)
        for _, rec in df.iterrows():
            r = len(rows) + 1  # 1-based sheet row
            line = ["'" + str(rec["Period"])]
            for header, col, formula in REPORT_COLUMNS:
                if formula:
                    line.append(formula.format(r=r))
                else:
                    v = _cell(rec[col])
                    if header in PERCENT_HEADERS and v != "":
                        v = round(v / 100, 6)  # stored as a fraction, shown as %
                    line.append(v)
            rows.append(line)
        sections.append((header_idx, first, len(rows) - 1))
        rows.append([])

    add_section("Month to month (last 12 months)", "Month", tables["monthly"])
    add_section("Week to week (last 12 weeks, Monday to Sunday)", "Week", tables["weekly"])
    add_section(f"By tenant: {tables['tenant_month']}", "Tenant", tables["tenants"])
    return rows, sections


def build_sheet_format_requests(sheet_id, rows, sections):
    """
    Sheets batchUpdate requests: bold title, section titles and headers; #,##0 for
    counts, 0.00% for rates, 0.00 for ages; gridlines off like the tracker's other tabs.
    """

    ncols = 1 + len(REPORT_COLUMNS)

    def rng(r0, r1, c0, c1):
        return {"sheetId": sheet_id, "startRowIndex": r0, "endRowIndex": r1,
                "startColumnIndex": c0, "endColumnIndex": c1}

    def bold(r0, r1, c1=ncols, size=None):
        fmt = {"textFormat": {"bold": True}}
        fields = "userEnteredFormat.textFormat.bold"
        if size:
            fmt["textFormat"]["fontSize"] = size
            fields += ",userEnteredFormat.textFormat.fontSize"
        return {"repeatCell": {"range": rng(r0, r1, 0, c1),
                               "cell": {"userEnteredFormat": fmt}, "fields": fields}}

    def numfmt(r0, r1, c0, c1, ftype, pattern):
        return {"repeatCell": {"range": rng(r0, r1, c0, c1),
                               "cell": {"userEnteredFormat": {"numberFormat": {"type": ftype, "pattern": pattern}}},
                               "fields": "userEnteredFormat.numberFormat"}}

    reqs = [bold(0, 1, 1, size=14)]
    for header_idx, _, _ in sections:
        reqs.append(bold(header_idx - 1, header_idx + 1))  # section title + header row
    first = min(f for _, f, _ in sections)
    last = max(l for _, _, l in sections) + 1
    reqs.append(numfmt(first, last, 1, ncols, "NUMBER", "#,##0"))
    for i, (header, _, _) in enumerate(REPORT_COLUMNS, start=1):
        if header in PERCENT_HEADERS:
            reqs.append(numfmt(first, last, i, i + 1, "PERCENT", "0.00%"))
        elif header in DAYS_HEADERS:
            reqs.append(numfmt(first, last, i, i + 1, "NUMBER", "0.00"))
    reqs.append({"updateSheetProperties": {
        "properties": {"sheetId": sheet_id, "gridProperties": {"hideGridlines": True}},
        "fields": "gridProperties.hideGridlines"}})
    reqs.append({"autoResizeDimensions": {"dimensions": {
        "sheetId": sheet_id, "dimension": "COLUMNS", "startIndex": 1, "endIndex": ncols}}})
    return reqs


def build_report_xlsx(tables, updated_at):
    """
    The same report as an .xlsx for the dashboard's "Download report" button.
    """

    import io

    buf = io.BytesIO()
    with pd.ExcelWriter(buf, engine="openpyxl") as xw:
        for name, key, first in (
            ("Month to month", "monthly", "Month"),
            ("Week to week", "weekly", "Week"),
            (f"By tenant {tables['tenant_month']}", "tenants", "Tenant"),
        ):
            df = tables[key].copy()
            out = pd.DataFrame({first: df["Period"]})
            for header, col, _ in REPORT_COLUMNS:
                if col:
                    out[header] = df[col].values
            out["Failures"] = df["Failures"].values
            out["Failure %"] = df["Failure %"].values
            out["Errors on successful %"] = df["Errors on successful %"].values
            out["Blocked"] = df["Blocked"].values
            out["Blocked %"] = df["Blocked %"].values
            out["Resubmitted %"] = df["Resubmitted %"].values
            out = out[[first] + [h for h, _, _ in REPORT_COLUMNS]]
            out.to_excel(xw, sheet_name=name[:31], index=False)
        defs = pd.DataFrame(
            [l.strip("|").split("|")[:3] for l in KPI_DEFINITIONS.strip().splitlines()[2:] if l.startswith("|")],
            columns=["KPI", "Definition", "Source"],
        ).apply(lambda c: c.str.replace("**", "", regex=False).str.replace("`", "", regex=False).str.strip())
        defs.to_excel(xw, sheet_name="Definitions", index=False)
        pd.DataFrame({"Generated (UTC)": [f"{updated_at:%Y-%m-%d %H:%M}"]}).to_excel(
            xw, sheet_name="Definitions", index=False, startrow=len(defs) + 2
        )
    return buf.getvalue()

# =====================================================================================
# Tenant PDF report (from utils/pdf_report.py), optional
# =====================================================================================
import datetime as dt
import io

try:
    import matplotlib

    matplotlib.use("Agg")
    import matplotlib.pyplot as plt
    import pandas as pd
    from reportlab.lib import colors
    from reportlab.lib.enums import TA_LEFT
    from reportlab.lib.pagesizes import A4
    from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet
    from reportlab.lib.units import mm
    from reportlab.platypus import (
        Image,
        KeepTogether,
        PageBreak,
        Paragraph,
        SimpleDocTemplate,
        Spacer,
        Table,
        TableStyle,
    )
    HAS_PDF = True
    PDF_IMPORT_ERROR = ""
except Exception as _e:  # reportlab / matplotlib not installed or failed to load
    HAS_PDF = False
    PDF_IMPORT_ERROR = f"{type(_e).__name__}: {_e}"

# Reference palette, light mode, categorical slots 1-4 in fixed order (validated).
BLUE, ORANGE, AQUA, YELLOW = "#257de0", "#f47230", "#00b894", "#f2a600"
TEXT, TEXT_2, GRID, SURFACE_2 = "#191919", "#666666", "#e6e6e6", "#f5f5f5"
GOOD_TEXT, BAD_TEXT = "#006c10", "#b3261e"

SERIES = {  # colour follows the measure, never its position
    "Successful": BLUE,
    "Failures": ORANGE,
    "Blocked": AQUA,
    "Failure %": ORANGE,
    "Errors on successful %": BLUE,
    "Blocked %": AQUA,
    "Resubmitted %": YELLOW,
    "Avg age of resubmitted (days)": ORANGE,
    "Median age of resubmitted (days)": BLUE,
    "Submissions": BLUE,
}

LABELS = {  # what the reader sees in legends
    "Errors on successful %": "Accepted with warnings %",
    "Resubmitted %": "Sent more than once %",
    "Median age of resubmitted (days)": "Median resend gap",
    "Avg age of resubmitted (days)": "Average resend gap",
}

if HAS_PDF:
    matplotlib.rcParams["font.family"] = ["DejaVu Sans"]
    PAGE_W, PAGE_H = A4
    MARGIN = 16 * mm
else:
    PAGE_W, PAGE_H, MARGIN = 595.28, 841.89, 45.35
CONTENT_W = PAGE_W - 2 * MARGIN


# ---------------------------------------------------------------------------
# Extra data for the "what went wrong" page
# ---------------------------------------------------------------------------

def load_tenant_issues(run_query, database, tenant, start, end, schema="vessel_reporting"):
    """
    Main failure reasons, Veslink warnings on accepted reports, and the vessels with
    the most problems, for one tenant (or all tenants when tenant == 'All').
    """

    params = {"tenant": tenant, "start": str(start), "end": str(end)}
    tenant_filter = "(%(tenant)s = 'All' OR {a}.tenant = %(tenant)s)"
    date_filter = "{a}.submitted_date_utc::date BETWEEN %(start)s AND %(end)s"

    # Group similar messages: drop the "error:" prefix, quoted values and everything
    # after the first bracket or colon (vessel names, URLs, schema dumps).
    reasons_sql = f"""
    with e as (
        select iff(error_type in ('Duplicate report', 'Zero ROB'), 'Blocked', 'Failure') as kind,
               error_type, imo,
               trim(left(regexp_replace(regexp_replace(regexp_replace(regexp_replace(error_message, '^error:', ''),
                    '''[^'']*''', '...'), '[\\\\(\\\\[{{:].*$', ''), ' for vessel .*$', ''), 70)) as reason
        from {database}.{schema}.veson_outbound_internal_error_logs e
        where {tenant_filter.format(a='e')} and {date_filter.format(a='e')}
        union all
        select 'Failure', 'submission', imo,
               trim(left(regexp_replace(regexp_replace(message, '''[^'']*''', '...'),
                    '[\\\\(\\\\[{{:].*$', ''), 70))
        from {database}.{schema}.veslink_submit s
        where s.success = 'false' and {tenant_filter.format(a='s')} and {date_filter.format(a='s')}
    )
    select kind, error_type, coalesce(nullif(reason, ''), error_type) as reason,
           count(*) as reports, count(distinct imo) as vessels
    from e group by 1, 2, 3 order by reports desc
    """
    warnings_sql = f"""
    select trim(left(f.value::string, 90)) as warning, count(*) as reports,
           count(distinct s.imo) as vessels
    from {database}.{schema}.veslink_submit s, table(flatten(input => s.formerrors)) f
    where s.success = 'true' and {tenant_filter.format(a='s')} and {date_filter.format(a='s')}
    group by 1 order by reports desc limit 8
    """
    vessels_sql = f"""
    with sub as (
        select imo, count(*) as submissions, count_if(success = 'false') as failed_submissions,
               count_if(success = 'true' and array_size(formerrors) > 0) as with_warnings
        from {database}.{schema}.veslink_submit s
        where {tenant_filter.format(a='s')} and {date_filter.format(a='s')}
        group by 1
    ),
    err as (
        select imo,
               count_if(error_type = 'transformation') as transformation_errors,
               count_if(error_type in ('Duplicate report', 'Zero ROB')) as blocked
        from {database}.{schema}.veson_outbound_internal_error_logs e
        where {tenant_filter.format(a='e')} and {date_filter.format(a='e')}
        group by 1
    ),
    names as (
        select imo, max(vessel_name) as vessel_name
        from prod_customer_data.veson_outbound.vessel_reporting_raw_reports_flattened
        group by imo
    )
    select coalesce(n.vessel_name, to_varchar(k.imo)) as vessel, k.imo,
           coalesce(sub.submissions, 0) as submissions,
           coalesce(sub.failed_submissions, 0) + coalesce(err.transformation_errors, 0) as failures,
           coalesce(err.blocked, 0) as blocked,
           coalesce(sub.with_warnings, 0) as with_warnings
    from (select imo from sub union select imo from err) k
    left join sub on sub.imo = k.imo
    left join err on err.imo = k.imo
    left join names n on n.imo = k.imo
    order by failures desc, blocked desc, with_warnings desc
    limit 10
    """
    return {
        "reasons": run_query(reasons_sql, params),
        "warnings": run_query(warnings_sql, params),
        "vessels": run_query(vessels_sql, params),
    }


# ---------------------------------------------------------------------------
# Charts
# ---------------------------------------------------------------------------

def _style_axes(ax, title, ylabel=None, pct=False):
    ax.set_title(title, loc="left", fontsize=11, color=TEXT, fontweight="bold", pad=10)
    for side in ("top", "right", "left"):
        ax.spines[side].set_visible(False)
    ax.spines["bottom"].set_color(GRID)
    ax.tick_params(colors=TEXT_2, labelsize=8, length=0)
    ax.grid(axis="y", color=GRID, linewidth=0.8)
    ax.set_axisbelow(True)
    if ylabel:
        ax.set_ylabel(ylabel, color=TEXT_2, fontsize=8)
    if pct:
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:.0f}%"))
    else:
        ax.yaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:,.0f}"))


def _to_image(fig, width=CONTENT_W, ratio=None):
    buf = io.BytesIO()
    fig.savefig(buf, format="png", dpi=200, bbox_inches="tight", facecolor="white")
    plt.close(fig)
    buf.seek(0)
    w, h = fig.get_size_inches()
    return Image(buf, width=width, height=width * (ratio or h / w))


def _short_labels(periods):
    out = []
    for p in periods:
        p = str(p).replace(" (so far)", "*")
        if p.startswith("Week "):  # "Week 48, 2026 (23 Nov 2026 to 29 Nov 2026)" -> "23 Nov"
            inner = p[p.find("(") + 1:]
            out.append(" ".join(inner.split(" ")[:2]) + ("*" if p.endswith("*") else ""))
        else:
            out.append(p.replace(" 20", " '"))
    return out


def chart_stacked_volumes(df, title):
    """Successful / failures / blocked per period, stacked, with a 2px-style white gap."""
    labels = _short_labels(df["Period"])
    fig, ax = plt.subplots(figsize=(8, 3.2))
    bottom = pd.Series(0.0, index=df.index)
    for name in ("Successful", "Failures", "Blocked"):
        vals = df[name].astype(float)
        ax.bar(labels, vals, bottom=bottom, color=SERIES[name], width=0.6,
               edgecolor="white", linewidth=1.2, label=name)
        bottom += vals
    for x, total in zip(labels, bottom):
        ax.text(x, total, f"{total:,.0f}", ha="center", va="bottom", fontsize=7, color=TEXT_2)
    _style_axes(ax, title, "Reports")
    ax.legend(frameon=False, fontsize=8, ncol=3, loc="upper left", bbox_to_anchor=(0, -0.12))
    ax.set_ylim(0, bottom.max() * 1.12 if bottom.max() > 0 else 1)
    return _to_image(fig)


def chart_lines(df, cols, title, pct=True, ylabel=None):
    """One axis, 2px lines, end-of-line direct labels plus a legend."""
    labels = _short_labels(df["Period"])
    fig, ax = plt.subplots(figsize=(8, 3.2))
    x = range(len(labels))
    for c in cols:
        y = df[c].astype(float).fillna(0)
        ax.plot(x, y, color=SERIES[c], linewidth=2, marker="o", markersize=4, label=LABELS.get(c, c))
        if len(y):
            v = y.iloc[-1]
            ax.annotate(f"{v:.1f}{'%' if pct else ' d'}", (len(labels) - 1, v),
                        xytext=(6, 0), textcoords="offset points", va="center",
                        fontsize=7, color=TEXT)
    ax.set_xticks(list(x))
    ax.set_xticklabels(labels)
    _style_axes(ax, title, ylabel, pct=pct)
    ax.set_ylim(bottom=0)
    ax.set_xlim(-0.4, len(labels) - 0.4 + 0.6)
    ax.legend(frameon=False, fontsize=8, ncol=min(4, len(cols)), loc="upper left",
              bbox_to_anchor=(0, -0.12))
    return _to_image(fig)


def chart_bars(df, col, title):
    labels = _short_labels(df["Period"])
    fig, ax = plt.subplots(figsize=(8, 3.0))
    vals = df[col].astype(float)
    ax.bar(labels, vals, color=SERIES.get(col, BLUE), width=0.6)
    for x, v in zip(labels, vals):
        ax.text(x, v, f"{v:,.0f}", ha="center", va="bottom", fontsize=7, color=TEXT_2)
    _style_axes(ax, title, "Reports")
    ax.set_ylim(0, vals.max() * 1.15 if len(vals) and vals.max() > 0 else 1)
    return _to_image(fig)


# ---------------------------------------------------------------------------
# PDF building blocks
# ---------------------------------------------------------------------------

def _styles():
    ss = getSampleStyleSheet()
    return {
        "title": ParagraphStyle("t", parent=ss["Title"], fontName="Helvetica-Bold", fontSize=20,
                                leading=24, alignment=TA_LEFT, textColor=colors.HexColor(TEXT),
                                spaceAfter=2),
        "subtitle": ParagraphStyle("st", parent=ss["Normal"], fontSize=10, leading=14,
                                   textColor=colors.HexColor(TEXT_2)),
        "h2": ParagraphStyle("h2", parent=ss["Heading2"], fontName="Helvetica-Bold", fontSize=13,
                             leading=16, textColor=colors.HexColor(TEXT), spaceBefore=10, spaceAfter=6),
        "body": ParagraphStyle("b", parent=ss["Normal"], fontSize=9.5, leading=13.5,
                               textColor=colors.HexColor(TEXT)),
        "small": ParagraphStyle("s", parent=ss["Normal"], fontSize=7.5, leading=10,
                                textColor=colors.HexColor(TEXT_2)),
        "cell": ParagraphStyle("c", parent=ss["Normal"], fontSize=7.5, leading=9.5,
                               textColor=colors.HexColor(TEXT)),
        "tile_label": ParagraphStyle("tl", parent=ss["Normal"], fontSize=8, leading=10,
                                     textColor=colors.HexColor(TEXT_2)),
        "tile_value": ParagraphStyle("tv", parent=ss["Normal"], fontName="Helvetica-Bold",
                                     fontSize=17, leading=21, textColor=colors.HexColor(TEXT)),
        "tile_delta": ParagraphStyle("td", parent=ss["Normal"], fontSize=7.5, leading=10,
                                     textColor=colors.HexColor(TEXT_2)),
    }


def _table(rows, col_widths, header=True, numeric_from=1, zebra=True):
    if header:
        hs = ParagraphStyle("hdr", fontName="Helvetica-Bold", fontSize=7, leading=8.5,
                            textColor=colors.HexColor(TEXT_2))
        hr = ParagraphStyle("hdr_r", parent=hs, alignment=2)
        rows = [[Paragraph(h, hr if i >= numeric_from else hs) if isinstance(h, str) else h
                 for i, h in enumerate(rows[0])]] + list(rows[1:])
    t = Table(rows, colWidths=col_widths, repeatRows=1 if header else 0)
    style = [
        ("FONT", (0, 0), (-1, -1), "Helvetica", 7.5),
        ("TEXTCOLOR", (0, 0), (-1, -1), colors.HexColor(TEXT)),
        ("VALIGN", (0, 0), (-1, -1), "MIDDLE"),
        ("ALIGN", (numeric_from, 0), (-1, -1), "RIGHT"),
        ("TOPPADDING", (0, 0), (-1, -1), 3),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 3),
        ("LINEBELOW", (0, 0), (-1, 0), 0.8, colors.HexColor("#bdbdbd")),
    ]
    if header:
        style += [("FONT", (0, 0), (-1, 0), "Helvetica-Bold", 7.5),
                  ("TEXTCOLOR", (0, 0), (-1, 0), colors.HexColor(TEXT_2))]
    if zebra:
        for i in range(1, len(rows)):
            if i % 2 == 0:
                style.append(("BACKGROUND", (0, i), (-1, i), colors.HexColor(SURFACE_2)))
    t.setStyle(TableStyle(style))
    return t


def _fmt_int(v):
    return f"{float(v):,.0f}"


def _fmt_pct(v):
    return f"{float(v):.2f}%"


def _change(cur, prev, kind, lower_is_better):
    """'+1.2 pts vs Oct 2026 (worse)' with the judgement in words, not only colour."""
    if prev is None:
        return "No earlier month to compare", TEXT_2
    diff = float(cur) - float(prev)
    if kind == "pct":
        txt = f"{diff:+.2f} pts"
    elif kind == "days":
        txt = f"{diff:+.1f} days"
    else:
        txt = f"{diff:+,.0f}" + (f" ({diff / float(prev) * 100:+.0f}%)" if float(prev) else "")
    if lower_is_better is None or abs(diff) < 1e-9:
        return txt, TEXT_2
    better = (diff < 0) if lower_is_better else (diff > 0)
    return f"{txt} - {'better' if better else 'worse'}", GOOD_TEXT if better else BAD_TEXT


def _tiles(cur, prev, prev_label, st):
    specs = [
        ("Submissions", "Submissions", "int", None),
        ("Failure rate", "Failure %", "pct", True),
        ("Accepted with warnings", "Errors on successful %", "pct", True),
        ("Blocked on purpose", "Blocked %", "pct", None),
        ("Sent more than once", "Resubmitted %", "pct", True),
        ("Typical resend gap (median)", "Median age of resubmitted (days)", "days", True),
    ]
    cells = []
    for label, col, kind, lower in specs:
        v = cur[col]
        value = _fmt_int(v) if kind == "int" else (_fmt_pct(v) if kind == "pct" else f"{float(v):.1f} days")
        delta, color = _change(v, None if prev is None else prev[col], kind, lower)
        cells.append([
            Paragraph(label, st["tile_label"]),
            Paragraph(value, st["tile_value"]),
            Paragraph(f'<font color="{color}">{delta}</font><br/>'
                      f'<font color="{TEXT_2}">vs {prev_label}</font>' if prev is not None
                      else delta, st["tile_delta"]),
        ])
    grid, row = [], []
    for c in cells:
        row.append(c)
        if len(row) == 3:
            grid.append(row)
            row = []
    w = CONTENT_W / 3
    t = Table(grid, colWidths=[w] * 3)
    t.setStyle(TableStyle([
        ("BOX", (0, 0), (-1, -1), 0.6, colors.HexColor(GRID)),
        ("INNERGRID", (0, 0), (-1, -1), 0.6, colors.HexColor(GRID)),
        ("VALIGN", (0, 0), (-1, -1), "TOP"),
        ("TOPPADDING", (0, 0), (-1, -1), 8),
        ("BOTTOMPADDING", (0, 0), (-1, -1), 8),
        ("LEFTPADDING", (0, 0), (-1, -1), 9),
    ]))
    return t


def _plain_language(cur, prev, month, issues):
    """Short sentences a non-technical reader can act on."""
    s = []
    sub = float(cur["Submissions"])
    line = f"<b>{sub:,.0f}</b> reports were sent to Veslink in {month}"
    if prev is not None and float(prev["Submissions"]):
        ch = (sub - float(prev["Submissions"])) / float(prev["Submissions"]) * 100
        line += f", {abs(ch):.0f}% {'more' if ch >= 0 else 'fewer'} than the month before"
    s.append(line + ".")

    reasons = issues["reasons"]
    fail = reasons[reasons["KIND"] == "Failure"] if not reasons.empty else reasons
    line = (f"<b>{float(cur['Failures']):,.0f}</b> reports failed ({float(cur['Failure %']):.2f}% of the "
            f"reports we tried to send) and need attention.")
    if not fail.empty:
        top = fail.iloc[0]
        line += f" The most common reason was <i>{_esc(top['REASON'])}</i> ({int(top['REPORTS']):,} reports)."
    s.append(line)

    warn = issues["warnings"]
    line = (f"<b>{float(cur['Errors on successful %']):.1f}%</b> of accepted reports came back from Veslink "
            f"with a warning.")
    if not warn.empty:
        line += f" The most frequent was <i>\"{_esc(str(warn.iloc[0]['WARNING']).rstrip('.'))}\"</i>."
    s.append(line + " These reports did reach Veslink, but usually need a voyage or port check in IMOS.")

    s.append(
        f"<b>{float(cur['Blocked']):,.0f}</b> reports were blocked on purpose: "
        f"{float(cur['Blocked: duplicate']):,.0f} were exact duplicates of a report already sent and "
        f"{float(cur['Blocked: zero ROB']):,.0f} had zero ROB for every fuel. No action is needed for these."
    )

    med = cur["Median age of resubmitted (days)"]
    avg = cur["Avg age of resubmitted (days)"]
    line = (f"<b>{float(cur['Resubmitted %']):.1f}%</b> of reports were sent more than once. ")
    if pd.notna(med):
        line += f"Most were corrected within <b>{float(med):.1f} days</b> (median)"
        if pd.notna(avg) and float(avg) > 2 * float(med) + 1:
            line += (f"; the average of {float(avg):.1f} days is higher because some old reports "
                     f"were resent")
        line += "."
    s.append(line)
    return s


def _esc(text):
    return (str(text).replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;"))


def _kpi_table_rows(df, first_header):
    head = [first_header, "Submitted", "Failures", "Failure %", "Accepted with warnings %",
            "Blocked", "Blocked %", "Sent more than once %", "Median resend gap (days)"]
    rows = [head]
    for _, r in df.iterrows():
        rows.append([
            str(r["Period"]),
            _fmt_int(r["Submissions"]), _fmt_int(r["Failures"]), _fmt_pct(r["Failure %"]),
            _fmt_pct(r["Errors on successful %"]), _fmt_int(r["Blocked"]), _fmt_pct(r["Blocked %"]),
            _fmt_pct(r["Resubmitted %"]),
            "" if pd.isna(r["Median age of resubmitted (days)"]) else f"{float(r['Median age of resubmitted (days)']):.1f}",
        ])
    return rows


# ---------------------------------------------------------------------------
# Public entry point
# ---------------------------------------------------------------------------

def build_tenant_pdf(daily, resub, tenant, run_query, database, today=None, months=6, weeks=12):
    """
    Build the PDF for one tenant ('All' for every tenant). Returns PDF bytes.
    """

    today = pd.Timestamp(today or dt.date.today())
    now = dt.datetime.now(dt.timezone.utc)
    if tenant != "All":
        daily = daily[daily["TENANT"] == tenant]
        resub = resub[resub["TENANT"] == tenant]

    tables = build_report_tables(daily, resub, today=today.date(), months=months, weeks=weeks)
    monthly, weekly = tables["monthly"], tables["weekly"]

    # Latest complete month (the current one is still in progress)
    complete = monthly[~monthly["Period"].str.contains("so far")]
    cur = complete.iloc[-1] if len(complete) else None
    prev = complete.iloc[-2] if len(complete) > 1 else None
    month_label = cur["Period"] if cur is not None else "-"
    month_start = (today.normalize().replace(day=1) - pd.Timedelta(days=1)).replace(day=1)
    month_end = today.normalize().replace(day=1) - pd.Timedelta(days=1)
    issues = load_tenant_issues(run_query, database, tenant, month_start.date(), month_end.date())

    st = _styles()
    name = "All tenants" if tenant == "All" else tenant
    story = []

    # ---- Page 1: summary -------------------------------------------------
    story.append(Paragraph("Veslink outbound report", st["title"]))
    story.append(Paragraph(
        f"<b>{_esc(name)}</b> &nbsp;|&nbsp; Focus month: <b>{month_label}</b> &nbsp;|&nbsp; "
        f"Trends: last {months} months and last {weeks} weeks &nbsp;|&nbsp; "
        f"Generated {now:%d %b %Y %H:%M} UTC", st["subtitle"]))
    story.append(Spacer(1, 10))

    if cur is None:
        story.append(Paragraph("No reports were found for this tenant in the selected period.", st["body"]))
    else:
        story.append(Paragraph(f"{month_label} at a glance", st["h2"]))
        story.append(_tiles(cur, prev, prev["Period"] if prev is not None else "", st))
        story.append(Spacer(1, 8))
        story.append(Paragraph("What this means", st["h2"]))
        for line in _plain_language(cur, prev, month_label, issues):
            story.append(Paragraph(f"&bull;&nbsp; {line}", st["body"]))
            story.append(Spacer(1, 4))

    story.append(Paragraph("How to read this report", st["h2"]))
    glossary = [
        ["Term", "Meaning"],
        ["Submissions", "Every attempt to send a report to Veslink."],
        ["Failures", "Reports Veslink rejected, plus reports we could not convert. These need action."],
        ["Accepted with warnings", "Veslink accepted the report but flagged a problem, e.g. "
                                   "\"Form cannot be accepted before arrival at port.\""],
        ["Blocked on purpose", "Reports stopped before Veslink because they were exact duplicates or "
                               "had zero ROB for every fuel. Not counted as failures."],
        ["Sent more than once", "The same report (vessel + report ID) was sent 2 or more times, "
                                "usually because it was corrected."],
        ["Resend gap", "Days between the first and the latest time a report was sent. The median "
                       "is the typical case; the average is pushed up by old reports resent later."],
        ["* in charts", "The month or week is still in progress."],
    ]
    story.append(_table([[Paragraph(f"<b>{_esc(a)}</b>", st["cell"]), Paragraph(_esc(b), st["cell"])]
                         if i else [a, b] for i, (a, b) in enumerate(glossary)],
                        [42 * mm, CONTENT_W - 42 * mm], numeric_from=2))

    # ---- Page 2: month to month -------------------------------------------
    story.append(PageBreak())
    story.append(Paragraph("Month to month", st["h2"]))
    story.append(Paragraph(
        "Each bar is one month, split into reports accepted by Veslink, failures and reports "
        "blocked on purpose. The number on top is the total.", st["small"]))
    story.append(chart_stacked_volumes(monthly, "Reports per month"))
    story.append(Spacer(1, 6))
    story.append(Paragraph(
        "Rates show the share of reports in each group, so months with different volumes can be "
        "compared. Lower is better for every line except Blocked, which is expected.", st["small"]))
    story.append(chart_lines(monthly, ["Failure %", "Errors on successful %", "Blocked %", "Resubmitted %"],
                             "Rates per month (%)"))

    # ---- Page 3: week to week ---------------------------------------------
    story.append(PageBreak())
    story.append(Paragraph("Week to week (Monday to Sunday)", st["h2"]))
    story.append(chart_bars(weekly, "Submissions", "Reports sent to Veslink per week"))
    story.append(Spacer(1, 4))
    story.append(chart_lines(weekly, ["Failure %", "Blocked %", "Resubmitted %"], "Rates per week (%)"))
    story.append(Spacer(1, 4))
    story.append(Paragraph(
        "Resend gap: how long after the first submission a report was sent again. When the "
        "average is far above the median, a few old reports were resent (for example a backfill).",
        st["small"]))
    story.append(chart_lines(weekly, ["Median age of resubmitted (days)", "Avg age of resubmitted (days)"],
                             "Resend gap per week (days)", pct=False, ylabel="Days"))

    # ---- Page 4: what went wrong ------------------------------------------
    story.append(PageBreak())
    story.append(Paragraph(f"What went wrong in {month_label}", st["h2"]))
    reasons = issues["reasons"]
    for kind, title, note in (
        ("Failure", "Main reasons reports failed", "These need a fix in the report, the mapping or IMOS."),
        ("Blocked", "Reports blocked on purpose", "Expected behaviour; listed for completeness."),
    ):
        part = reasons[reasons["KIND"] == kind].head(8) if not reasons.empty else reasons
        story.append(Paragraph(f"<b>{title}</b> - {note}", st["body"]))
        story.append(Spacer(1, 3))
        if part.empty:
            story.append(Paragraph("None in this month.", st["small"]))
        else:
            rows = [["Reason", "Type", "Reports", "Vessels"]] + [
                [Paragraph(_esc(r["REASON"]), st["cell"]), r["ERROR_TYPE"], _fmt_int(r["REPORTS"]),
                 _fmt_int(r["VESSELS"])] for _, r in part.iterrows()]
            story.append(_table(rows, [CONTENT_W - 70 * mm, 34 * mm, 18 * mm, 18 * mm], numeric_from=2))
        story.append(Spacer(1, 8))

    warn = issues["warnings"]
    story.append(Paragraph("<b>Most common Veslink warnings on accepted reports</b>", st["body"]))
    story.append(Spacer(1, 3))
    if warn.empty:
        story.append(Paragraph("None in this month.", st["small"]))
    else:
        rows = [["Warning from Veslink", "Reports", "Vessels"]] + [
            [Paragraph(_esc(r["WARNING"]), st["cell"]), _fmt_int(r["REPORTS"]), _fmt_int(r["VESSELS"])]
            for _, r in warn.iterrows()]
        story.append(_table(rows, [CONTENT_W - 36 * mm, 18 * mm, 18 * mm]))
    story.append(Spacer(1, 8))

    ves = issues["vessels"]
    story.append(Paragraph("<b>Vessels with the most problems</b> - sorted by failures, then blocked",
                           st["body"]))
    story.append(Spacer(1, 3))
    if ves.empty:
        story.append(Paragraph("None in this month.", st["small"]))
    else:
        rows = [["Vessel", "IMO", "Submissions", "Failures", "Blocked", "Accepted w/ warnings"]] + [
            [Paragraph(_esc(r["VESSEL"]), st["cell"]), str(r["IMO"]), _fmt_int(r["SUBMISSIONS"]),
             _fmt_int(r["FAILURES"]), _fmt_int(r["BLOCKED"]), _fmt_int(r["WITH_WARNINGS"])]
            for _, r in ves.iterrows()]
        story.append(_table(rows, [CONTENT_W - 112 * mm, 22 * mm, 22 * mm, 20 * mm, 18 * mm, 30 * mm],
                            numeric_from=1))

    # ---- Page 5: tables -----------------------------------------------------
    story.append(PageBreak())
    story.append(Paragraph("All numbers", st["h2"]))
    cw = [32 * mm] + [(CONTENT_W - 32 * mm) / 8] * 8
    story.append(KeepTogether([Paragraph("<b>Month to month</b>", st["body"]), Spacer(1, 3),
                               _table(_kpi_table_rows(monthly, "Month"), cw)]))
    story.append(Spacer(1, 10))
    wk = weekly.copy()
    wk["Period"] = _short_labels(wk["Period"])
    wk["Period"] = ["Week of " + p for p in wk["Period"]]
    story.append(KeepTogether([Paragraph("<b>Week to week</b>", st["body"]), Spacer(1, 3),
                               _table(_kpi_table_rows(wk, "Week"), cw)]))
    story.append(Spacer(1, 8))
    story.append(Paragraph(
        "Source: veslink_submit, raw_reports_flattened_bookkeeping and "
        "veson_outbound_internal_error_logs (PROD). Dates are UTC and use the report's submitted date. "
        "* = period still in progress.", st["small"]))

    if tenant == "All":
        _append_tenant_comparison(story, daily, resub, month_start, month_end, month_label, st)

    buf = io.BytesIO()

    def _footer(canvas, doc):
        canvas.saveState()
        canvas.setFont("Helvetica", 7)
        canvas.setFillColor(colors.HexColor(TEXT_2))
        canvas.drawString(MARGIN, 9 * mm, f"Veslink outbound report - {name} - {month_label}")
        canvas.drawRightString(PAGE_W - MARGIN, 9 * mm, f"Page {doc.page}")
        canvas.restoreState()

    doc = SimpleDocTemplate(buf, pagesize=A4, leftMargin=MARGIN, rightMargin=MARGIN,
                            topMargin=14 * mm, bottomMargin=16 * mm,
                            title=f"Veslink outbound report - {name}", author="Veslink KPI dashboard")
    doc.build(story, onFirstPage=_footer, onLaterPages=_footer)
    return buf.getvalue()


def _append_tenant_comparison(story, daily, resub, start, end, month_label, st):
    d = daily[(daily["DAY"] >= start) & (daily["DAY"] <= end)]
    r = resub[(resub["DAY"] >= start) & (resub["DAY"] <= end)]
    rows = []
    for tenant, tdf in d.groupby("TENANT"):
        one = build_kpis(tdf, "All", r[r["TENANT"] == tenant])
        if not one.empty and one.iloc[0]["Submissions"] > 0:
            row = one.iloc[0].to_dict()
            row["Period"] = tenant
            rows.append(row)
    if not rows:
        return
    df = pd.DataFrame(rows).sort_values("Submissions", ascending=False)
    story.append(PageBreak())
    story.append(Paragraph(f"Tenants compared - {month_label}", st["h2"]))

    top = df.head(12).iloc[::-1]
    fig, ax = plt.subplots(figsize=(8, 0.35 * len(top) + 1.2))
    ax.barh(range(len(top)), top["Failure %"].astype(float), color=ORANGE, height=0.6)
    for y, v in zip(range(len(top)), top["Failure %"].astype(float)):
        ax.text(v, y, f" {v:.2f}%", va="center", fontsize=7, color=TEXT)
    _style_axes(ax, "Failure rate by tenant, highest volume first (%)")
    ax.yaxis.set_major_formatter(matplotlib.ticker.NullFormatter())
    ax.set_yticks(range(len(top)))
    ax.set_yticklabels(top["Period"].tolist())
    ax.grid(axis="x", color=GRID, linewidth=0.8)
    ax.grid(axis="y", visible=False)
    ax.xaxis.set_major_formatter(matplotlib.ticker.FuncFormatter(lambda v, _: f"{v:.1f}%"))
    story.append(_to_image(fig))
    cw = [32 * mm] + [(CONTENT_W - 32 * mm) / 8] * 8
    story.append(_table(_kpi_table_rows(df, "Tenant"), cw))

# =====================================================================================
# Tenant Word report (.docx): no extra packages. The .docx is written with zipfile and
# the charts are drawn with Pillow, which Streamlit itself depends on.
# =====================================================================================
import html as _html
import math
import zipfile
from xml.sax.saxutils import escape as _xml_esc

try:
    from PIL import Image as _PILImage, ImageDraw as _PILDraw, ImageFont as _PILFont
    HAS_PIL = True
except Exception:
    HAS_PIL = False

DOCX_CONTENT_CM = 17.8  # A4 width minus 2 x 1.6 cm margins

_GLOSSARY = [
    ("Submissions", "Every attempt to send a report to Veslink."),
    ("Failures", "Reports Veslink rejected, plus reports we could not convert. These need action."),
    ("Accepted with warnings", "Veslink accepted the report but flagged a problem, e.g. "
                               "\"Form cannot be accepted before arrival at port.\""),
    ("Blocked on purpose", "Reports stopped before Veslink because they were exact duplicates or "
                           "had zero ROB for every fuel. Not counted as failures."),
    ("Sent more than once", "The same report (vessel + report ID) was sent 2 or more times, "
                            "usually because it was corrected."),
    ("Resend gap", "Days between the first and the latest time a report was sent. The median "
                   "is the typical case; the average is pushed up by old reports resent later."),
    ("* in charts", "The month or week is still in progress."),
]


# ---------------------------------------------------------------------------
# Charts as PNG (Pillow)
# ---------------------------------------------------------------------------

_FONT_CACHE = {}
_FONT_FILES = {
    False: ["DejaVuSans.ttf", "/usr/share/fonts/truetype/dejavu/DejaVuSans.ttf",
            "LiberationSans-Regular.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-Regular.ttf",
            "Arial.ttf", "/System/Library/Fonts/Supplemental/Arial.ttf"],
    True: ["DejaVuSans-Bold.ttf", "/usr/share/fonts/truetype/dejavu/DejaVuSans-Bold.ttf",
           "LiberationSans-Bold.ttf", "/usr/share/fonts/truetype/liberation/LiberationSans-Bold.ttf",
           "Arial Bold.ttf", "/System/Library/Fonts/Supplemental/Arial Bold.ttf"],
}


def _font(size, bold=False):
    key = (size, bold)
    if key not in _FONT_CACHE:
        font = None
        for path in _FONT_FILES[bold]:
            try:
                font = _PILFont.truetype(path, size)
                break
            except Exception:
                pass
        if font is None:
            try:
                font = _PILFont.load_default(size=size)  # Pillow 10.1+
            except Exception:
                font = _PILFont.load_default()
        _FONT_CACHE[key] = font
    return _FONT_CACHE[key]


def _rgb(c):
    return tuple(int(c[i:i + 2], 16) for i in (1, 3, 5))


def _ptext(d, xy, s, font, fill, ha="l", va="t"):
    l, t, r, b = d.textbbox((0, 0), s, font=font)
    w, h = r - l, b - t
    x = xy[0] - {"l": 0, "c": w / 2, "r": w}[ha] - l
    y = xy[1] - {"t": 0, "m": h / 2, "b": h}[va] - t
    d.text((x, y), s, font=font, fill=_rgb(fill) if isinstance(fill, str) else fill)
    return w, h


def _ticks(vmax, n=4):
    if not vmax or vmax <= 0 or vmax != vmax:
        vmax = 1
    raw = vmax / n
    exp = 10 ** math.floor(math.log10(raw))
    step = next(m * exp for m in (1, 2, 2.5, 5, 10) if m * exp >= raw - 1e-12)
    k = max(1, math.ceil(vmax / step - 1e-9))
    return [i * step for i in range(k + 1)]


def _num_label(v, pct=False):
    s = f"{v:,.0f}" if abs(v) >= 10 or v == int(v) else f"{v:g}"
    return s + ("%" if pct else "")


def _png(img):
    buf = io.BytesIO()
    img.save(buf, "PNG", optimize=True)
    return buf.getvalue()


def _axes(title, labels, vmax, pct, legend, size=(1600, 640)):
    """White canvas with title, y gridlines and labels, x labels and a legend underneath."""
    W, H = size
    img = _PILImage.new("RGB", size, "white")
    d = _PILDraw.Draw(img)
    _ptext(d, (6, 6), title, _font(30, True), TEXT)
    ticks = _ticks(vmax)
    f = _font(21)
    tl = [_num_label(t, pct) for t in ticks]
    left = 18 + max(d.textlength(t, font=f) for t in tl) + 16
    top, right = 76, W - 120
    bottom = H - (110 if legend else 56)
    for t, lab in zip(ticks, tl):
        y = bottom - t / ticks[-1] * (bottom - top)
        d.line([(left, y), (right, y)], fill=_rgb(GRID), width=2)
        _ptext(d, (left - 14, y), lab, f, TEXT_2, "r", "m")
    d.line([(left, bottom), (right, bottom)], fill=_rgb("#bdbdbd"), width=2)
    n = max(len(labels), 1)
    slot = (right - left) / n
    xs = [left + slot * (i + 0.5) for i in range(len(labels))]
    for x, lab in zip(xs, labels):
        _ptext(d, (x, bottom + 12), lab, f, TEXT_2, "c", "t")
    if legend:
        x, y = left, H - 34
        for name, color in legend:
            d.rectangle([x, y - 10, x + 20, y + 10], fill=_rgb(color))
            w, _ = _ptext(d, (x + 30, y), name, f, TEXT, "l", "m")
            x += 30 + w + 40

    def ymap(v):
        return bottom - max(float(v), 0) / ticks[-1] * (bottom - top)

    return img, d, xs, slot, ymap


def png_stacked_volumes(df, title):
    labels = _short_labels(df["Period"])
    series = [("Successful", BLUE), ("Failures", ORANGE), ("Blocked", AQUA)]
    totals = [sum(float(df[n].iloc[i]) for n, _ in series) for i in range(len(df))]
    img, d, xs, slot, ym = _axes(title, labels, max(totals or [0]) * 1.1, False, series)
    bw = slot * 0.6
    for i, x in enumerate(xs):
        base = 0.0
        for name, color in series:
            v = float(df[name].iloc[i])
            if v > 0:
                d.rectangle([x - bw / 2, ym(base + v), x + bw / 2, ym(base)],
                            fill=_rgb(color), outline="white", width=2)
            base += v
        _ptext(d, (x, ym(base) - 6), f"{base:,.0f}", _font(19), TEXT_2, "c", "b")
    return _png(img)


def png_bars(df, col, title):
    labels = _short_labels(df["Period"])
    vals = [float(v) for v in df[col]]
    img, d, xs, slot, ym = _axes(title, labels, max(vals or [0]) * 1.12, False, None, (1600, 600))
    bw = slot * 0.6
    for x, v in zip(xs, vals):
        if v > 0:
            d.rectangle([x - bw / 2, ym(v), x + bw / 2, ym(0)], fill=_rgb(SERIES.get(col, BLUE)))
        _ptext(d, (x, ym(v) - 6), f"{v:,.0f}", _font(19), TEXT_2, "c", "b")
    return _png(img)


def png_lines(df, cols, title, pct=True):
    labels = _short_labels(df["Period"])
    ys = {c: [float(v) for v in df[c].astype(float).fillna(0)] for c in cols}
    vmax = max([max(v) for v in ys.values() if v] or [0])
    legend = [(LABELS.get(c, c), SERIES[c]) for c in cols]
    img, d, xs, slot, ym = _axes(title, labels, vmax * 1.1, pct, legend)
    for c in cols:
        color = _rgb(SERIES[c])
        pts = [(x, ym(v)) for x, v in zip(xs, ys[c])]
        if len(pts) > 1:
            d.line(pts, fill=color, width=4, joint="curve")
        for x, y in pts:
            d.ellipse([x - 6, y - 6, x + 6, y + 6], fill=color)
        if pts:
            _ptext(d, (pts[-1][0] + 14, pts[-1][1]),
                   f"{ys[c][-1]:.1f}{'%' if pct else ' d'}", _font(19), TEXT, "l", "m")
    return _png(img)


def png_tenant_failures(df, title):
    top = df.head(12)
    names = [str(t) for t in top["Period"]]
    vals = [float(v) for v in top["Failure %"]]
    f, row_h, W = _font(21), 46, 1600
    H = 90 + row_h * len(names) + 20
    img = _PILImage.new("RGB", (W, H), "white")
    d = _PILDraw.Draw(img)
    _ptext(d, (6, 6), title, _font(30, True), TEXT)
    left = 20 + max(d.textlength(n, font=f) for n in names) + 16
    right = W - 150
    vmax = max(vals + [0]) or 1
    for i, (n, v) in enumerate(zip(names, vals)):
        y = 86 + i * row_h + row_h / 2
        _ptext(d, (left - 14, y), n, f, TEXT, "r", "m")
        x1 = left + v / vmax * (right - left)
        d.rectangle([left, y - row_h * 0.3, max(x1, left + 2), y + row_h * 0.3], fill=_rgb(ORANGE))
        _ptext(d, (x1 + 10, y), f"{v:.2f}%", _font(19), TEXT, "l", "m")
    return _png(img)


# ---------------------------------------------------------------------------
# Minimal .docx writer
# ---------------------------------------------------------------------------

_W_NS = ('xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main" '
         'xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships" '
         'xmlns:wp="http://schemas.openxmlformats.org/drawingml/2006/wordprocessingDrawing" '
         'xmlns:a="http://schemas.openxmlformats.org/drawingml/2006/main" '
         'xmlns:pic="http://schemas.openxmlformats.org/drawingml/2006/picture"')
_TAG_RE = re.compile(r"(<[^>]+>)")


def _run(s, size=None, color=None, bold=False, italic=False):
    rpr = ("<w:b/>" if bold else "") + ("<w:i/>" if italic else "")
    if color:
        rpr += f'<w:color w:val="{color.lstrip("#")}"/>'
    if size:
        rpr += f'<w:sz w:val="{int(round(size * 2))}"/><w:szCs w:val="{int(round(size * 2))}"/>'
    rpr = f"<w:rPr>{rpr}</w:rPr>" if rpr else ""
    return f'<w:r>{rpr}<w:t xml:space="preserve">{_xml_esc(s)}</w:t></w:r>'


def _runs(markup, size=None, color=None, bold=False):
    """The same light markup the PDF uses (<b>, <i>, <font color>, <br/>, &amp; ...) as Word runs."""
    out, b, i, colors_ = [], bold, False, [color]
    for part in _TAG_RE.split(str(markup)):
        if not part:
            continue
        if part.startswith("<"):
            tag = part.lower()
            if tag == "<b>":
                b = True
            elif tag == "</b>":
                b = bold
            elif tag == "<i>":
                i = True
            elif tag == "</i>":
                i = False
            elif tag.startswith("<font"):
                m = re.search(r'color="(#[0-9a-fA-F]{6})"', part)
                colors_.append(m.group(1) if m else colors_[-1])
            elif tag == "</font>" and len(colors_) > 1:
                colors_.pop()
            elif tag.startswith("<br"):
                out.append("<w:r><w:br/></w:r>")
            continue
        out.append(_run(_html.unescape(part), size, colors_[-1], b, i))
    return "".join(out)


def _ppr(style=None, align=None, before=0, after=100, keep_next=False):
    p = f'<w:pStyle w:val="{style}"/>' if style else ""
    p += "<w:keepNext/>" if keep_next else ""
    p += f'<w:spacing w:before="{before}" w:after="{after}"/>'
    p += f'<w:jc w:val="{align}"/>' if align else ""
    return f"<w:pPr>{p}</w:pPr>"


class _Docx:
    def __init__(self):
        self.body = []
        self.media = []

    def para(self, markup, size=None, color=None, bold=False, align=None, before=0, after=100,
             keep_next=False, style=None):
        self.body.append(f"<w:p>{_ppr(style, align, before, after, keep_next)}"
                         f"{_runs(markup, size, color, bold)}</w:p>")

    def heading(self, text, level=1):
        style = "Title" if level == 0 else f"Heading{level}"
        self.body.append(f"<w:p>{_ppr(style, keep_next=True, before=0 if level == 0 else 200, after=120)}"
                         f"{_run(text)}</w:p>")

    def page_break(self):
        self.body.append('<w:p><w:r><w:br w:type="page"/></w:r></w:p>')

    def image(self, png, width_cm=DOCX_CONTENT_CM):
        n = len(self.media) + 1
        self.media.append(png)
        w, h = _PILImage.open(io.BytesIO(png)).size
        cx = int(width_cm * 360000)
        cy = int(cx * h / w)
        self.body.append(
            f'<w:p>{_ppr(before=60, after=60)}<w:r><w:drawing>'
            f'<wp:inline distT="0" distB="0" distL="0" distR="0"><wp:extent cx="{cx}" cy="{cy}"/>'
            f'<wp:docPr id="{n}" name="Chart {n}"/>'
            f'<a:graphic><a:graphicData uri="http://schemas.openxmlformats.org/drawingml/2006/picture">'
            f'<pic:pic><pic:nvPicPr><pic:cNvPr id="{n}" name="chart{n}.png"/><pic:cNvPicPr/></pic:nvPicPr>'
            f'<pic:blipFill><a:blip r:embed="rIdImg{n}"/><a:stretch><a:fillRect/></a:stretch></pic:blipFill>'
            f'<pic:spPr><a:xfrm><a:off x="0" y="0"/><a:ext cx="{cx}" cy="{cy}"/></a:xfrm>'
            f'<a:prstGeom prst="rect"><a:avLst/></a:prstGeom></pic:spPr></pic:pic>'
            f'</a:graphicData></a:graphic></wp:inline></w:drawing></w:r></w:p>'
        )

    def table(self, rows, widths_cm, header=True, numeric_from=1, zebra=True, size=8, box=False):
        """rows: lists of cells; a cell is markup text, or ('raw', paragraphs_xml)."""
        tw = [int(w * 567) for w in widths_cm]
        line = '<w:{0} w:val="single" w:sz="4" w:space="0" w:color="E6E6E6"/>'
        nil = '<w:{0} w:val="nil"/>'
        sides = ["top", "left", "bottom", "right", "insideH", "insideV"]
        borders = "".join((line if box or s == "insideH" else nil).format(s) for s in sides)
        xml = [f'<w:tbl><w:tblPr><w:tblW w:w="{sum(tw)}" w:type="dxa"/><w:tblBorders>{borders}</w:tblBorders>'
               f'<w:tblLayout w:type="fixed"/><w:tblCellMar><w:top w:w="40" w:type="dxa"/>'
               f'<w:left w:w="90" w:type="dxa"/><w:bottom w:w="40" w:type="dxa"/>'
               f'<w:right w:w="90" w:type="dxa"/></w:tblCellMar></w:tblPr><w:tblGrid>'
               + "".join(f'<w:gridCol w:w="{w}"/>' for w in tw) + "</w:tblGrid>"]
        for r, row in enumerate(rows):
            is_head = header and r == 0
            xml.append("<w:tr>" + ("<w:trPr><w:tblHeader/></w:trPr>" if is_head else "<w:trPr><w:cantSplit/></w:trPr>"))
            for c, cell in enumerate(row):
                tc = f'<w:tcW w:w="{tw[c]}" w:type="dxa"/>'
                if is_head:
                    tc += '<w:tcBorders><w:bottom w:val="single" w:sz="8" w:space="0" w:color="BDBDBD"/></w:tcBorders>'
                elif zebra and r % 2 == 0:
                    tc += f'<w:shd w:val="clear" w:color="auto" w:fill="{SURFACE_2.lstrip("#")}"/>'
                tc += '<w:vAlign w:val="top"/>' if box else '<w:vAlign w:val="center"/>'
                if isinstance(cell, tuple) and cell[0] == "raw":
                    inner = cell[1]
                else:
                    align = "right" if c >= numeric_from else None
                    inner = (f"<w:p>{_ppr(align=align, after=0)}"
                             f"{_runs(cell, size, TEXT_2 if is_head else None, bold=is_head)}</w:p>")
                xml.append(f"<w:tc><w:tcPr>{tc}</w:tcPr>{inner}</w:tc>")
            xml.append("</w:tr>")
        xml.append("</w:tbl>")
        self.body.append("".join(xml))
        self.para("", after=60)  # Word needs a paragraph between consecutive tables

    def save(self, title, footer_text):
        sect = ('<w:sectPr><w:footerReference w:type="default" r:id="rIdFooter"/>'
                '<w:pgSz w:w="11906" w:h="16838"/>'
                '<w:pgMar w:top="794" w:right="907" w:bottom="907" w:left="907" w:header="454" '
                'w:footer="454" w:gutter="0"/></w:sectPr>')
        document = (f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                    f'<w:document {_W_NS}><w:body>{"".join(self.body)}{sect}</w:body></w:document>')
        small = dict(size=7, color=TEXT_2)
        footer = (f'<?xml version="1.0" encoding="UTF-8" standalone="yes"?><w:ftr {_W_NS}><w:p><w:pPr>'
                  f'<w:tabs><w:tab w:val="right" w:pos="{int(DOCX_CONTENT_CM * 567)}"/></w:tabs>'
                  f'<w:spacing w:before="0" w:after="0"/></w:pPr>{_run(footer_text, **small)}'
                  f'<w:r><w:tab/></w:r>{_run("Page ", **small)}'
                  '<w:r><w:fldChar w:fldCharType="begin"/></w:r>'
                  '<w:r><w:instrText xml:space="preserve"> PAGE </w:instrText></w:r>'
                  '<w:r><w:fldChar w:fldCharType="separate"/></w:r>'
                  f'{_run("1", **small)}<w:r><w:fldChar w:fldCharType="end"/></w:r></w:p></w:ftr>')
        heading = ('<w:style w:type="paragraph" w:styleId="{id}"><w:name w:val="{name}"/>'
                   '<w:basedOn w:val="Normal"/><w:next w:val="Normal"/><w:qFormat/>'
                   '<w:pPr><w:keepNext/><w:outlineLvl w:val="{lvl}"/></w:pPr>'
                   '<w:rPr><w:b/><w:color w:val="191919"/><w:sz w:val="{sz}"/><w:szCs w:val="{sz}"/></w:rPr></w:style>')
        styles = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                  '<w:styles xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">'
                  '<w:docDefaults><w:rPrDefault><w:rPr>'
                  '<w:rFonts w:ascii="Calibri" w:hAnsi="Calibri" w:eastAsia="Calibri" w:cs="Calibri"/>'
                  '<w:color w:val="191919"/><w:sz w:val="19"/><w:szCs w:val="19"/><w:lang w:val="en-GB"/>'
                  '</w:rPr></w:rPrDefault><w:pPrDefault><w:pPr><w:spacing w:after="100" w:line="264" '
                  'w:lineRule="auto"/></w:pPr></w:pPrDefault></w:docDefaults>'
                  '<w:style w:type="paragraph" w:default="1" w:styleId="Normal"><w:name w:val="Normal"/>'
                  '<w:qFormat/></w:style>'
                  + heading.format(id="Title", name="Title", lvl=0, sz=40)
                  + heading.format(id="Heading1", name="heading 1", lvl=0, sz=26)
                  + heading.format(id="Heading2", name="heading 2", lvl=1, sz=21)
                  + '<w:style w:type="table" w:default="1" w:styleId="TableNormal">'
                  '<w:name w:val="Normal Table"/><w:tblPr><w:tblInd w:w="0" w:type="dxa"/>'
                  '<w:tblCellMar><w:top w:w="0" w:type="dxa"/><w:left w:w="108" w:type="dxa"/>'
                  '<w:bottom w:w="0" w:type="dxa"/><w:right w:w="108" w:type="dxa"/></w:tblCellMar>'
                  '</w:tblPr></w:style></w:styles>')
        rels = ['<Relationship Id="rIdStyles" Type="http://schemas.openxmlformats.org/officeDocument/2006/'
                'relationships/styles" Target="styles.xml"/>',
                '<Relationship Id="rIdFooter" Type="http://schemas.openxmlformats.org/officeDocument/2006/'
                'relationships/footer" Target="footer1.xml"/>']
        rels += [f'<Relationship Id="rIdImg{n}" Type="http://schemas.openxmlformats.org/officeDocument/2006/'
                 f'relationships/image" Target="media/chart{n}.png"/>' for n in range(1, len(self.media) + 1)]
        rel_head = ('<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                    '<Relationships xmlns="http://schemas.openxmlformats.org/package/2006/relationships">')
        created = dt.datetime.now(dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        files = {
            "[Content_Types].xml": (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?>'
                '<Types xmlns="http://schemas.openxmlformats.org/package/2006/content-types">'
                '<Default Extension="rels" ContentType="application/vnd.openxmlformats-package.relationships+xml"/>'
                '<Default Extension="xml" ContentType="application/xml"/>'
                '<Default Extension="png" ContentType="image/png"/>'
                '<Override PartName="/word/document.xml" ContentType="application/vnd.openxmlformats-'
                'officedocument.wordprocessingml.document.main+xml"/>'
                '<Override PartName="/word/styles.xml" ContentType="application/vnd.openxmlformats-'
                'officedocument.wordprocessingml.styles+xml"/>'
                '<Override PartName="/word/footer1.xml" ContentType="application/vnd.openxmlformats-'
                'officedocument.wordprocessingml.footer+xml"/>'
                '<Override PartName="/docProps/core.xml" ContentType="application/vnd.openxmlformats-'
                'package.core-properties+xml"/></Types>'),
            "_rels/.rels": (
                rel_head + '<Relationship Id="rId1" Type="http://schemas.openxmlformats.org/officeDocument/'
                '2006/relationships/officeDocument" Target="word/document.xml"/>'
                '<Relationship Id="rId2" Type="http://schemas.openxmlformats.org/package/2006/relationships/'
                'metadata/core-properties" Target="docProps/core.xml"/></Relationships>'),
            "docProps/core.xml": (
                '<?xml version="1.0" encoding="UTF-8" standalone="yes"?><cp:coreProperties '
                'xmlns:cp="http://schemas.openxmlformats.org/package/2006/metadata/core-properties" '
                'xmlns:dc="http://purl.org/dc/elements/1.1/" xmlns:dcterms="http://purl.org/dc/terms/" '
                'xmlns:xsi="http://www.w3.org/2001/XMLSchema-instance">'
                f'<dc:title>{_xml_esc(title)}</dc:title><dc:creator>Veslink KPI dashboard</dc:creator>'
                f'<dcterms:created xsi:type="dcterms:W3CDTF">{created}</dcterms:created></cp:coreProperties>'),
            "word/document.xml": document,
            "word/styles.xml": styles,
            "word/footer1.xml": footer,
            "word/_rels/document.xml.rels": rel_head + "".join(rels) + "</Relationships>",
        }
        buf = io.BytesIO()
        with zipfile.ZipFile(buf, "w", zipfile.ZIP_DEFLATED) as z:
            z.writestr("[Content_Types].xml", files.pop("[Content_Types].xml"))
            for name, data in files.items():
                z.writestr(name, data)
            for n, png in enumerate(self.media, start=1):
                z.writestr(f"word/media/chart{n}.png", png)
        return buf.getvalue()


# ---------------------------------------------------------------------------
# The report (same content as the PDF)
# ---------------------------------------------------------------------------

def _docx_tiles(doc, cur, prev):
    specs = [
        ("Submissions", "Submissions", "int", None),
        ("Failure rate", "Failure %", "pct", True),
        ("Accepted with warnings", "Errors on successful %", "pct", True),
        ("Blocked on purpose", "Blocked %", "pct", None),
        ("Sent more than once", "Resubmitted %", "pct", True),
        ("Typical resend gap (median)", "Median age of resubmitted (days)", "days", True),
    ]
    cells = []
    for label, col, kind, lower in specs:
        v = cur[col]
        if kind == "int":
            value = _fmt_int(v)
        elif kind == "pct":
            value = _fmt_pct(v)
        else:
            value = "-" if pd.isna(v) else f"{float(v):.1f} days"
        delta, color = _change(v, None if prev is None else prev[col], kind, lower)
        if "nan" in delta:
            delta, color = "-", TEXT_2
        xml = (f"<w:p>{_ppr(after=20)}{_run(label, 8, TEXT_2)}</w:p>"
               f"<w:p>{_ppr(after=20)}{_run(value, 16, TEXT, bold=True)}</w:p>"
               f"<w:p>{_ppr(after=0)}{_run(delta, 7.5, color)}</w:p>")
        if prev is not None:
            xml += f"<w:p>{_ppr(after=0)}{_run('vs ' + str(prev['Period']), 7.5, TEXT_2)}</w:p>"
        cells.append(("raw", xml))
    w = DOCX_CONTENT_CM / 3
    doc.table([cells[:3], cells[3:]], [w] * 3, header=False, zebra=False, box=True)


def _docx_kpi_rows(df, first_header):
    return [[_esc(c) for c in row] for row in _kpi_table_rows(df, first_header)]


def build_tenant_docx(daily, resub, tenant, run_query, database, today=None, months=6, weeks=12):
    """
    Word version of the tenant report ('All' for every tenant). Returns .docx bytes.
    """

    today = pd.Timestamp(today or dt.date.today())
    now = dt.datetime.now(dt.timezone.utc)
    if tenant != "All":
        daily = daily[daily["TENANT"] == tenant]
        resub = resub[resub["TENANT"] == tenant]

    tables = build_report_tables(daily, resub, today=today.date(), months=months, weeks=weeks)
    monthly, weekly = tables["monthly"], tables["weekly"]
    complete = monthly[~monthly["Period"].str.contains("so far")]
    cur = complete.iloc[-1] if len(complete) else None
    prev = complete.iloc[-2] if len(complete) > 1 else None
    month_label = cur["Period"] if cur is not None else "-"
    month_end = today.normalize().replace(day=1) - pd.Timedelta(days=1)
    month_start = month_end.replace(day=1)
    issues = load_tenant_issues(run_query, database, tenant, month_start.date(), month_end.date())

    name = "All tenants" if tenant == "All" else tenant
    doc = _Docx()
    charts = HAS_PIL

    # ---- Page 1: summary
    doc.heading("Veslink outbound report", 0)
    doc.para(f"<b>{_esc(name)}</b>  |  Focus month: <b>{_esc(month_label)}</b>  |  "
             f"Trends: last {months} months and last {weeks} weeks  |  "
             f"Generated {now:%d %b %Y %H:%M} UTC", size=10, color=TEXT_2, after=200)
    if cur is None:
        doc.para("No reports were found for this tenant in the selected period.")
    else:
        doc.heading(f"{month_label} at a glance")
        _docx_tiles(doc, cur, prev)
        doc.heading("What this means")
        for line in _plain_language(cur, prev, month_label, issues):
            doc.para("•  " + line, after=80)
    doc.heading("How to read this report")
    doc.table([["Term", "Meaning"]] + [[f"<b>{_esc(a)}</b>", _esc(b)] for a, b in _GLOSSARY],
              [4.2, DOCX_CONTENT_CM - 4.2], numeric_from=2)

    # ---- Page 2: month to month
    doc.page_break()
    doc.heading("Month to month")
    doc.para("Each bar is one month, split into reports accepted by Veslink, failures and reports "
             "blocked on purpose. The number on top is the total.", size=8, color=TEXT_2)
    if charts:
        doc.image(png_stacked_volumes(monthly, "Reports per month"))
    doc.para("Rates show the share of reports in each group, so months with different volumes can be "
             "compared. Lower is better for every line except Blocked, which is expected.",
             size=8, color=TEXT_2, before=120)
    if charts:
        doc.image(png_lines(monthly, ["Failure %", "Errors on successful %", "Blocked %", "Resubmitted %"],
                            "Rates per month (%)"))

    # ---- Page 3: week to week
    doc.page_break()
    doc.heading("Week to week (Monday to Sunday)")
    if charts:
        doc.image(png_bars(weekly, "Submissions", "Reports sent to Veslink per week"))
        doc.image(png_lines(weekly, ["Failure %", "Blocked %", "Resubmitted %"], "Rates per week (%)"))
    doc.para("Resend gap: how long after the first submission a report was sent again. When the "
             "average is far above the median, a few old reports were resent (for example a backfill).",
             size=8, color=TEXT_2, before=80)
    if charts:
        doc.image(png_lines(weekly, ["Median age of resubmitted (days)", "Avg age of resubmitted (days)"],
                            "Resend gap per week (days)", pct=False))
    if not charts:
        doc.para("(Charts left out: Pillow isn't available.)", size=8, color=TEXT_2)

    # ---- Page 4: what went wrong
    doc.page_break()
    doc.heading(f"What went wrong in {month_label}")
    reasons = issues["reasons"]
    for kind, title, note in (
        ("Failure", "Main reasons reports failed", "These need a fix in the report, the mapping or IMOS."),
        ("Blocked", "Reports blocked on purpose", "Expected behaviour; listed for completeness."),
    ):
        part = reasons[reasons["KIND"] == kind].head(8) if not reasons.empty else reasons
        doc.para(f"<b>{title}</b> - {note}", keep_next=True, before=120)
        if part.empty:
            doc.para("None in this month.", size=8, color=TEXT_2)
        else:
            doc.table([["Reason", "Type", "Reports", "Vessels"]] + [
                [_esc(r["REASON"]), _esc(r["ERROR_TYPE"]), _fmt_int(r["REPORTS"]), _fmt_int(r["VESSELS"])]
                for _, r in part.iterrows()], [10.8, 3.4, 1.8, 1.8], numeric_from=2)

    warn = issues["warnings"]
    doc.para("<b>Most common Veslink warnings on accepted reports</b>", keep_next=True, before=120)
    if warn.empty:
        doc.para("None in this month.", size=8, color=TEXT_2)
    else:
        doc.table([["Warning from Veslink", "Reports", "Vessels"]] + [
            [_esc(r["WARNING"]), _fmt_int(r["REPORTS"]), _fmt_int(r["VESSELS"])]
            for _, r in warn.iterrows()], [14.2, 1.8, 1.8])

    ves = issues["vessels"]
    doc.para("<b>Vessels with the most problems</b> - sorted by failures, then blocked",
             keep_next=True, before=120)
    if ves.empty:
        doc.para("None in this month.", size=8, color=TEXT_2)
    else:
        doc.table([["Vessel", "IMO", "Submissions", "Failures", "Blocked", "Accepted w/ warnings"]] + [
            [_esc(r["VESSEL"]), _esc(r["IMO"]), _fmt_int(r["SUBMISSIONS"]), _fmt_int(r["FAILURES"]),
             _fmt_int(r["BLOCKED"]), _fmt_int(r["WITH_WARNINGS"])]
            for _, r in ves.iterrows()], [6.6, 2.2, 2.2, 2.0, 1.8, 3.0])

    # ---- Page 5: all numbers
    doc.page_break()
    doc.heading("All numbers")
    cw = [3.2] + [(DOCX_CONTENT_CM - 3.2) / 8] * 8
    doc.para("<b>Month to month</b>", keep_next=True)
    doc.table(_docx_kpi_rows(monthly, "Month"), cw)
    wk = weekly.copy()
    wk["Period"] = ["Week of " + p for p in _short_labels(wk["Period"])]
    doc.para("<b>Week to week</b>", keep_next=True, before=120)
    doc.table(_docx_kpi_rows(wk, "Week"), cw)
    doc.para("Source: veslink_submit, raw_reports_flattened_bookkeeping and "
             "veson_outbound_internal_error_logs (PROD). Dates are UTC and use the report's submitted "
             "date. * = period still in progress.", size=7.5, color=TEXT_2, before=120)

    # ---- Tenants compared (All only)
    if tenant == "All":
        d = daily[(daily["DAY"] >= month_start) & (daily["DAY"] <= month_end)]
        r = resub[(resub["DAY"] >= month_start) & (resub["DAY"] <= month_end)]
        rows = []
        for t, tdf in d.groupby("TENANT"):
            one = build_kpis(tdf, "All", r[r["TENANT"] == t])
            if not one.empty and one.iloc[0]["Submissions"] > 0:
                row = one.iloc[0].to_dict()
                row["Period"] = t
                rows.append(row)
        if rows:
            df = pd.DataFrame(rows).sort_values("Submissions", ascending=False)
            doc.page_break()
            doc.heading(f"Tenants compared - {month_label}")
            if charts:
                doc.image(png_tenant_failures(df, "Failure rate by tenant, highest volume first (%)"))
            doc.table(_docx_kpi_rows(df, "Tenant"), cw)

    return doc.save(f"Veslink outbound report - {name}",
                    f"Veslink outbound report - {name} - {month_label}")


# =====================================================================================
# Dashboard (from pages/11_KPI_Dashboard.py)
# =====================================================================================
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
    return load_kpi_daily_q(run_query, DATABASE, SCHEMA)


@st.cache_data(ttl=3600)
def load_resubmitted_reports():
    return load_resubmitted_reports_q(run_query, DATABASE, SCHEMA)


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
    return run_query(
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
    return run_query(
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


# Streamlit 1.43+: clicking a download button doesn't rerun the app, so the
# download isn't interrupted by a rerun (older versions just rerun as before).
import inspect as _inspect

_NO_RERUN = (
    {"on_click": "ignore"}
    if "on_click" in _inspect.signature(st.download_button).parameters
    and tuple(int(x) for x in st.__version__.split(".")[:2]) >= (1, 43)
    else {}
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
            if HAS_XLSX:
                st.download_button(
                    "Download report",
                    data=build_report_xlsx(tables, now),
                    file_name=f"veslink_kpi_report_{now:%Y-%m-%d}.xlsx",
                    mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                    type="primary",
                    use_container_width=True,
                    key="download_report",
                    **_NO_RERUN,
                )
            else:
                st.caption("Download report needs openpyxl (see pyproject.toml).")
            st.caption(
                "Last 12 months, last 12 weeks and tenants for the last complete month. "
                "Not affected by the filters above."
            )
            st.link_button("Open Google Sheet", SHEET_URL, use_container_width=True)
            st.caption(
                "The sheet is refreshed daily by the report job "
                "(it can't be written from Snowsight)."
            )

        with st.expander("Tenant report", expanded=True):
            tenants = ["All"] + sorted(df_all["TENANT"].dropna().unique().tolist())
            rep_tenant = st.selectbox(
                "Tenant", tenants, key="rep_tenant",
                format_func=lambda t: "All tenants" if t == "All" else t,
            )
            formats = ["Word (.docx)"] + (["PDF"] if HAS_PDF else [])
            rep_format = st.radio("Format", formats, horizontal=True, key="rep_format")
            if st.button("Create report", use_container_width=True, key="create_report"):
                for k in ("rep_bytes", "rep_error", "rep_for"):
                    st.session_state.pop(k, None)
                with st.spinner(f"Building report for {rep_tenant}..."):
                    try:
                        build = build_tenant_pdf if rep_format == "PDF" else build_tenant_docx
                        st.session_state["rep_bytes"] = build(
                            df_all, resub_all, rep_tenant, run_query, DATABASE,
                        )
                        st.session_state["rep_for"] = (rep_tenant, rep_format)
                    except Exception as e:  # show the reason instead of failing silently
                        st.session_state["rep_error"] = e
            if st.session_state.get("rep_error") is not None:
                st.error("The report could not be built:")
                st.exception(st.session_state["rep_error"])
            if st.session_state.get("rep_bytes") and st.session_state.get("rep_for") == (rep_tenant, rep_format):
                name = "all_tenants" if rep_tenant == "All" else rep_tenant
                is_pdf = rep_format == "PDF"
                st.download_button(
                    f"Download {'PDF' if is_pdf else 'Word document'}",
                    data=st.session_state["rep_bytes"],
                    file_name=f"veslink_report_{name}_{dt.date.today():%Y-%m-%d}.{'pdf' if is_pdf else 'docx'}",
                    mime="application/pdf" if is_pdf else
                    "application/vnd.openxmlformats-officedocument.wordprocessingml.document",
                    type="primary",
                    use_container_width=True,
                    key="download_tenant_report",
                    **_NO_RERUN,
                )
            st.caption(
                "Summary in plain words, charts for the last 6 months and 12 weeks, "
                "top problems and vessels for the last complete month. "
                "Not affected by the filters above."
                + ("" if HAS_PDF else " PDF needs reportlab and matplotlib, which aren't installed here; "
                   "the Word file has the same content.")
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
