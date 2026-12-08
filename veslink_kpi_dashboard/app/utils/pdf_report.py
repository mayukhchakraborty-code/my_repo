"""
Tenant-specific PDF report for the Veslink outbound KPIs.

Pages:
  1. Summary: latest complete month in numbers, the change from the month before,
     and plain-language sentences explaining what happened.
  2. Month-to-month charts (volumes and rates).
  3. Week-to-week charts (volumes, rates, resubmission age).
  4. What went wrong: main failure reasons, Veslink warnings on accepted reports,
     and the vessels with the most problems.
  5. Full monthly and weekly tables, and the definitions.

Uses the same numbers as the dashboard (utils.kpi_utils). No Streamlit imports.
"""

import datetime as dt
import io

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt  # noqa: E402
import pandas as pd  # noqa: E402
from reportlab.lib import colors  # noqa: E402
from reportlab.lib.enums import TA_LEFT  # noqa: E402
from reportlab.lib.pagesizes import A4  # noqa: E402
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet  # noqa: E402
from reportlab.lib.units import mm  # noqa: E402
from reportlab.platypus import (  # noqa: E402
    Image,
    KeepTogether,
    PageBreak,
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)

from utils.kpi_utils import build_kpis, build_report_tables  # noqa: E402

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

matplotlib.rcParams["font.family"] = ["Helvetica", "Arial", "DejaVu Sans"]

PAGE_W, PAGE_H = A4
MARGIN = 16 * mm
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
