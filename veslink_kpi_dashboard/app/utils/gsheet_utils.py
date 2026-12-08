"""
Writes the KPI report to the Google Sheet.

Auth: a Google service account, given as JSON in the GOOGLE_SERVICE_ACCOUNT_JSON
environment variable (same pattern as SNOWFLAKE_CREDENTIALS). Share the sheet with
the service account's email as Editor.
"""

import json
import os

GOOGLE_KPI_SHEET_ID = os.getenv(
    "GOOGLE_KPI_SHEET_ID", "143GLMhT1T4rji2Lf9lJPHL9y0oaULyiQFQVcRR3yuL0"
)
LIVE_TAB = os.getenv("GOOGLE_KPI_LIVE_TAB", "Sheet3")
SNAPSHOT_PREFIX = "KPI report "
SHEET_URL = f"https://docs.google.com/spreadsheets/d/{GOOGLE_KPI_SHEET_ID}/edit"


def is_configured():
    return bool(os.getenv("GOOGLE_SERVICE_ACCOUNT_JSON"))


def _spreadsheet():
    import gspread

    info = json.loads(os.environ["GOOGLE_SERVICE_ACCOUNT_JSON"])
    client = gspread.service_account_from_dict(info)
    return client.open_by_key(GOOGLE_KPI_SHEET_ID)


def _write_tab(ws, rows, sections):
    from utils.kpi_utils import build_sheet_format_requests

    ncols = max(len(r) for r in rows)
    if ws.row_count < len(rows) + 5 or ws.col_count < ncols:
        ws.resize(rows=max(ws.row_count, len(rows) + 5), cols=max(ws.col_count, ncols))
    ws.clear()
    padded = [r + [""] * (ncols - len(r)) for r in rows]
    ws.update(range_name="A1", values=padded, value_input_option="USER_ENTERED")
    ws.spreadsheet.batch_update(
        {"requests": build_sheet_format_requests(ws.id, rows, sections)}
    )


def publish_live(rows, sections):
    """Overwrite the live tab (Sheet3) with the latest report."""
    sh = _spreadsheet()
    _write_tab(sh.worksheet(LIVE_TAB), rows, sections)
    return SHEET_URL


def save_snapshot(rows, sections, day):
    """Save the report as its own tab, e.g. 'KPI report 2026-12-03'. Re-running the
    same day replaces that day's tab instead of adding a second one."""
    import gspread

    sh = _spreadsheet()
    title = f"{SNAPSHOT_PREFIX}{day:%Y-%m-%d}"
    try:
        ws = sh.worksheet(title)
    except gspread.WorksheetNotFound:
        ws = sh.add_worksheet(title=title, rows=len(rows) + 5, cols=max(len(r) for r in rows))
    _write_tab(ws, rows, sections)
    return title
