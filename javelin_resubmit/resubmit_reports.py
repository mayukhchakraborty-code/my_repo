"""Resubmit Noon Report (Javelin) reports for a vessel within a time window.

Flow:
  1. Log in (Auth0) on the tenant URL.
  2. Settings -> Change IMO -> enter the IMO.
  3. Open the report list filtered by from/to (URL query), optionally narrowed
     by an exact start/end time.
  4. Open every report (row "..." -> Edit) and press "Submit changes".

SAFE BY DEFAULT: nothing is submitted unless --submit is passed. Without it the
script opens each report, checks it for validation errors and records what it
would do.

Status written per report:
  DONE                        submitted successfully
  ERROR - cannot submit       validation / submit error (skipped, script continues)
  DRY RUN - would submit      --submit not passed and no errors found

Credentials are read from env vars (never hard-code them):
  JAVELIN_USER, JAVELIN_PASS

Example (dry run):
  export JAVELIN_USER='user@example.com' JAVELIN_PASS='...'
  python resubmit_reports.py --url https://javelin.v3.noonreport.app/ \
      --imo 9442017 --from 2026-09-02 --to 2026-10-01

Example (real run):
  python resubmit_reports.py ... --submit
"""

import argparse
import csv
import os
import re
import sys
from datetime import datetime, timedelta, timezone
from urllib.parse import urlparse

from playwright.sync_api import TimeoutError as PWTimeout
from playwright.sync_api import sync_playwright

STATE_FILE = "javelin_auth_state.json"
ROW_TIME_RE = re.compile(r"([A-Z][a-z]{2}) (\d{1,2}), (\d{2}):(\d{2}) UTC([+-]\d{2}):?(\d{2})?")
ERROR_BANNER = "Please correct the errors"


def parse_args():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--url", required=True, help="Tenant URL, e.g. https://javelin.v3.noonreport.app/")
    p.add_argument("--imo", required=True, help="IMO number to switch to")
    p.add_argument("--from", dest="date_from", required=True, help="List filter start date YYYY-MM-DD")
    p.add_argument("--to", dest="date_to", required=True, help="List filter end date YYYY-MM-DD")
    p.add_argument("--start", help="Optional exact start 'YYYY-MM-DD HH:MM' (UTC) to narrow the list")
    p.add_argument("--end", help="Optional exact end 'YYYY-MM-DD HH:MM' (UTC) to narrow the list")
    p.add_argument("--submit", action="store_true", help="Actually press Submit changes (default: dry run)")
    p.add_argument("--headless", action="store_true", help="Run without a visible browser")
    p.add_argument("--out", default="resubmit_results.csv", help="CSV report path")
    return p.parse_args()


def utc(s):
    return datetime.strptime(s, "%Y-%m-%d %H:%M").replace(tzinfo=timezone.utc)


def row_datetime_utc(text, year):
    """Parse 'Sep 30, 12:00 UTC+05:00' from a row into an aware UTC datetime."""
    m = ROW_TIME_RE.search(text)
    if not m:
        return None
    mon, day, hh, mm, off_h, off_m = m.groups()
    sign = -1 if off_h.startswith("-") else 1
    offset = timedelta(hours=abs(int(off_h)), minutes=int(off_m or 0)) * sign
    local = datetime.strptime(f"{year} {mon} {day} {hh}:{mm}", "%Y %b %d %H:%M")
    return (local - offset).replace(tzinfo=timezone.utc)


# ---------------------------------------------------------------- login / IMO
def login(page, base_url):
    user, pwd = os.environ.get("JAVELIN_USER"), os.environ.get("JAVELIN_PASS")
    page.goto(base_url)
    page.wait_for_load_state("networkidle")
    if urlparse(page.url).netloc == urlparse(base_url).netloc:
        return  # saved session still valid
    if not (user and pwd):
        sys.exit("Set JAVELIN_USER and JAVELIN_PASS environment variables.")
    # Auth0 universal login: identifier step, then password step.
    page.get_by_label(re.compile("Email", re.I)).fill(user)
    page.get_by_role("button", name=re.compile("^Continue$", re.I)).click()
    page.locator("input[type=password]").wait_for()
    page.locator("input[type=password]").fill(pwd)
    page.get_by_role("button", name=re.compile("^Continue$|Log in", re.I)).first.click()
    page.wait_for_url(re.compile(re.escape(urlparse(base_url).netloc)), timeout=60_000)
    page.wait_for_load_state("networkidle")


def set_imo(page, base_url, imo):
    base = base_url.rstrip("/")
    page.goto(f"{base}/settings/")
    page.get_by_role("button", name="Change IMO").click()
    page.wait_for_url(re.compile("choose-imo"))
    page.locator("input#imo").fill(str(imo))
    page.get_by_role("button", name="Continue").click()
    page.wait_for_url(re.compile(r"/report"), timeout=60_000)
    page.wait_for_load_state("networkidle")


# --------------------------------------------------------------- report list
def list_url(base_url, d_from, d_to):
    return f"{base_url.rstrip('/')}/report/?from={d_from}&to={d_to}"


def open_list(page, base_url, d_from, d_to):
    page.goto(list_url(base_url, d_from, d_to))
    page.wait_for_load_state("networkidle")
    expand = page.get_by_role("button", name="Expand all")
    try:
        expand.wait_for(timeout=15_000)
        expand.click()
    except PWTimeout:
        pass  # no passages in range
    page.wait_for_timeout(500)


def report_rows(page):
    # A report row is a list item showing "Last updated: ..."
    return page.locator("li").filter(has_text="Last updated")


def in_window(row_text, year, start, end):
    if not (start or end):
        return True
    dt = row_datetime_utc(row_text, year)
    if dt is None:
        return False
    return (start is None or dt >= start) and (end is None or dt <= end)


def select_row_indices(page, year, start, end):
    rows = report_rows(page)
    return [i for i in range(rows.count()) if in_window(rows.nth(i).inner_text(), year, start, end)]


# ------------------------------------------------------------------- process
def has_errors(page):
    if page.get_by_text(ERROR_BANNER).count():
        return True
    # red error-count badges next to section names in the side nav
    return page.locator("[class*=error i], [class*=Error]").filter(has_text=re.compile(r"^\d+$")).count() > 0


def process_report(page, submit):
    """Called on /report/edit/. Returns (status, detail)."""
    page.wait_for_load_state("networkidle")
    if has_errors(page):
        return "ERROR - cannot submit", "validation errors shown on report"
    if not submit:
        return "DRY RUN - would submit", ""

    page.get_by_role("button", name=re.compile("Submit changes", re.I)).click()
    # Optional confirmation dialog
    try:
        dlg = page.get_by_role("dialog")
        dlg.wait_for(timeout=3_000)
        dlg.get_by_role("button", name=re.compile("confirm|yes|submit|send|ok", re.I)).first.click()
    except PWTimeout:
        pass

    try:
        # Success: the app leaves the edit page (it showed /report/view/ after cancel)
        page.wait_for_url(re.compile(r"/report/(view|\?)"), timeout=30_000)
        return "DONE", ""
    except PWTimeout:
        if has_errors(page):
            return "ERROR - cannot submit", "validation errors after submit"
        return "ERROR - cannot submit", "no confirmation of submission within 30s"


def run(args):
    year = args.date_from[:4]
    start = utc(args.start) if args.start else None
    end = utc(args.end) if args.end else None
    results = []

    with sync_playwright() as pw:
        browser = pw.chromium.launch(headless=args.headless)
        ctx = browser.new_context(storage_state=STATE_FILE if os.path.exists(STATE_FILE) else None)
        page = ctx.new_page()
        page.set_default_timeout(20_000)

        login(page, args.url)
        ctx.storage_state(path=STATE_FILE)
        set_imo(page, args.url, args.imo)

        open_list(page, args.url, args.date_from, args.date_to)
        indices = select_row_indices(page, year, start, end)
        print(f"{len(indices)} report(s) in window; mode = {'SUBMIT' if args.submit else 'DRY RUN'}")

        for n, idx in enumerate(indices, 1):
            rec = {"index": idx, "report_id": "", "row": "", "status": "", "detail": ""}
            try:
                open_list(page, args.url, args.date_from, args.date_to)
                row = report_rows(page).nth(idx)
                rec["row"] = " | ".join(row.inner_text().split("\n")[:3])
                row.get_by_role("button").last.click()
                page.get_by_role("button", name="Edit", exact=True).click()
                page.wait_for_url(re.compile(r"/report/edit/"))
                rec["report_id"] = re.search(r"reportId=([^&]+)", page.url).group(1)
                rec["status"], rec["detail"] = process_report(page, args.submit)
            except Exception as e:  # any failure on one report must not stop the run
                rec["status"], rec["detail"] = "ERROR - cannot submit", f"{type(e).__name__}: {str(e)[:150]}"
            print(f"[{n}/{len(indices)}] {rec['report_id'] or rec['row']}: {rec['status']} {rec['detail']}")
            results.append(rec)

            # leave the edit page without saving if we did not submit
            if "/report/edit/" in page.url:
                try:
                    page.get_by_role("button", name="Cancel editing").click()
                except Exception:
                    pass

        browser.close()

    with open(args.out, "w", newline="") as f:
        w = csv.DictWriter(f, fieldnames=["index", "report_id", "row", "status", "detail"])
        w.writeheader()
        w.writerows(results)

    done = sum(r["status"] == "DONE" for r in results)
    errs = sum(r["status"].startswith("ERROR") for r in results)
    print(f"\nSummary: {done} done, {errs} error, {len(results) - done - errs} dry-run. CSV: {args.out}")


if __name__ == "__main__":
    run(parse_args())
