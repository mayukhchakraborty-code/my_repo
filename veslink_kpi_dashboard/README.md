# Veslink Outbound KPI Dashboard

A new Streamlit page, `app/pages/11_KPI_Dashboard.py`, built in the same shape as
`veslink-outbound-transformation-lambda/report_dashboard`. It uses the same
`lib.integrations.snowflake_engine`, the same ENV/DATABASE/SCHEMA switch and the same sidebar "Filters" form.

Tabs:
- **KPIs**: month-to-month or week-to-week KPIs, cards for the latest complete period, charts, a per-tenant table and the KPI definitions.
- **Success**: successful submissions, with the same columns as `6_Success_Dashboard.py`. There's an option to show only those with form errors. **Re-submit is left out on purpose.**
- **Error**: internal errors plus failed submissions, with the same columns as `5_Error_Dashboard.py`, and a `KPI_CATEGORY` column (Failure or Blocked).

Tables (read-only): `veslink_submit`, `raw_reports_flattened_bookkeeping`, `veson_outbound_internal_error_logs`.

## Run locally (SSO)

```bash
cd app && ../.venv/bin/streamlit run Home.py --server.port 8511
```

`.env` sets `ENV=prod` and `SNOWFLAKE_AUTHENTICATOR=externalbrowser`. The engine file is copied unchanged from the repo.

## Add it to the deployed dashboard

Copy `app/pages/11_KPI_Dashboard.py` into `report_dashboard/app/pages/`. No other file changes are needed.

## Report download and Google Sheet

Sheet: https://docs.google.com/spreadsheets/d/143GLMhT1T4rji2Lf9lJPHL9y0oaULyiQFQVcRR3yuL0/edit

- **Download report** (sidebar, Report section): an .xlsx with tabs for month to month (last 12 months), week to week (last 12 weeks), by tenant (last complete month) and definitions.
- **Sheet3** is the live tab. It holds the same report. Counts are values and rates are formulas (for example Failure % `=IFERROR(F/(B+E),0)`), so each number can be traced.
- **Daily snapshot**: `app/daily_kpi_report.py` refreshes Sheet3 and saves that day's report as a new tab named `KPI report YYYY-MM-DD`. Running it twice on the same day replaces that day's tab instead of adding another one.

The shared logic is in `app/utils/kpi_utils.py` (KPIs, report tables, sheet layout, xlsx) and `app/utils/gsheet_utils.py` (writing to Google).

### Setting up the daily trigger

1. Create a Google service account (GCP > IAM > Service accounts > Keys > JSON). Share the sheet with its `client_email` as **Editor**.
2. Set `GOOGLE_SERVICE_ACCOUNT_JSON` to the key JSON, in the deployment's secrets or in `.env` locally. This also turns on the dashboard's "Update Google Sheet now" button.
3. Schedule the job once a day. For example, at 06:00 UTC with cron:

```bash
0 6 * * * cd "/path/to/veslink_kpi_dashboard/app" && ../.venv/bin/python daily_kpi_report.py >> ../daily_kpi_report.log 2>&1
```

In the deployed setup, use the platform's scheduler (for example a scheduled GitHub Action or ECS task) with the same env vars as the dashboard plus `GOOGLE_SERVICE_ACCOUNT_JSON`. The Snowflake login must be non-interactive (key pair, as in the deployed `SNOWFLAKE_CREDENTIALS`), not SSO.

To check what would be written without touching the sheet:

```bash
cd app && ../.venv/bin/python daily_kpi_report.py --dry-run
```

## Tenant PDF report

Sidebar -> **Tenant PDF report**: pick a tenant (or All tenants), click **Create PDF**, then **Download PDF**.
Built by `app/utils/pdf_report.py` (reportlab + matplotlib), it ignores the sidebar filters and contains:

1. Summary for the last complete month: six KPI tiles with the change vs the month before
   (labelled better/worse), plain-language explanation, and a glossary.
2. Month-to-month charts (last 6 months): reports per month (accepted / failures / blocked) and rates.
3. Week-to-week charts (last 12 weeks): submissions, rates, and the resend gap (median vs average).
4. What went wrong in the last complete month: failure reasons, blocked reasons, top Veslink
   warnings on accepted reports, and the 10 vessels with the most problems.
5. All numbers: monthly and weekly tables.
6. (All tenants only) Tenants compared: failure rate per tenant and a KPI table per tenant.

Samples are in `sample_reports/`.
