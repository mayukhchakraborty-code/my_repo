"""
Veslink outbound KPI logic shared by the KPI dashboard page, its "Download report"
button and the daily Google Sheet job, so all three show the same numbers.
No Streamlit imports here.
"""

import datetime as dt

import pandas as pd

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


def load_kpi_daily(run_query, database, schema=SCHEMA):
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



def load_resubmitted_reports(run_query, database, schema=SCHEMA):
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
