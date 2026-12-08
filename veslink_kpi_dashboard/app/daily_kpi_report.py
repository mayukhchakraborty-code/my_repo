"""
Daily job: refresh the live KPI tab (Sheet3) and save today's report as a new tab.

    cd app && ../.venv/bin/python daily_kpi_report.py            # refresh Sheet3 + save today's tab
    cd app && ../.venv/bin/python daily_kpi_report.py --dry-run  # print what would be written

Needs the same Snowflake env vars as the dashboard plus GOOGLE_SERVICE_ACCOUNT_JSON.
Schedule it once a day (cron, launchd, or the deployment's scheduler); see README.
"""

import argparse
import datetime as dt
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from dotenv import load_dotenv  # noqa: E402

load_dotenv()

from utils.kpi_utils import (  # noqa: E402
    build_report_tables,
    build_sheet_values,
    load_kpi_daily,
    load_resubmitted_reports,
)

ENV = os.getenv("ENV", "dev")
DATABASE = "PROD_customer_data" if ENV == "prod" else "STAGE_customer_data"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--dry-run", action="store_true")
    args = ap.parse_args()

    from lib.integrations import snowflake_engine  # connects on import

    now = dt.datetime.now(dt.timezone.utc)
    daily = load_kpi_daily(snowflake_engine.run_query, DATABASE)
    resub = load_resubmitted_reports(snowflake_engine.run_query, DATABASE)
    tables = build_report_tables(daily, resub, today=now.date())
    rows, sections = build_sheet_values(tables, now)

    if args.dry_run:
        for r in rows:
            print(r)
        return

    from utils import gsheet_utils

    gsheet_utils.publish_live(rows, sections)
    title = gsheet_utils.save_snapshot(rows, sections, now.date())
    print(f"Updated {gsheet_utils.LIVE_TAB} and saved '{title}' in {gsheet_utils.SHEET_URL}")


if __name__ == "__main__":
    main()
