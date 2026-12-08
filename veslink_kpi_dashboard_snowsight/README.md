# Veslink KPI Dashboard - Snowsight (Streamlit in Snowflake)

## Quick start (Snowsight workspace, container runtime) - use this

1. Open the app's workspace, open the main file, replace all its code with
   **`streamlit_app_single_file.py`**. Nothing else is needed (no `utils/` folder).
2. Run. KPIs, Success and Error tabs work with the pre-installed packages.
3. Optional: to enable the .xlsx download and the PDF, replace the workspace's
   `pyproject.toml` with the one in this folder and run again.

Why the first try failed ("Connection error ... Failed to fetch"): the workspace had only the
main file, so `from utils import ...` had nothing to import, and the container runtime ignores
`environment.yml`, so reportlab / matplotlib / openpyxl were never installed.

The multi-file layout below (`streamlit_app.py` + `utils/`) is for a stage-based deploy.

Same dashboard as `veslink_kpi_dashboard/app/pages/11_KPI_Dashboard.py`, packaged to run
inside Snowsight. Read-only: every query is a SELECT.

```
veslink_kpi_dashboard_snowsight/
├── streamlit_app.py          main file (the KPI page)
├── environment.yml           packages (Snowflake Anaconda channel)
├── utils/
│   ├── snowflake_session.py  run_query() on the active Snowpark session
│   ├── kpi_utils.py          copied unchanged
│   └── pdf_report.py         copied unchanged
├── deploy.sql                stage + CREATE STREAMLIT (fill placeholders)
└── snowflake.yml             same, for `snow streamlit deploy`
```

## What changed vs the local page

| Local | Snowsight |
|---|---|
| `lib/integrations/snowflake_engine` (connector, SSO / key pair, `.env`) | `utils/snowflake_session.py`: `get_active_session()`, no login |
| `%(name)s` params | rewritten to `?` and bound by Snowpark (same queries) |
| `ENV` -> PROD / STAGE | `DATABASE = "PROD_CUSTOMER_DATA"` at the top of `streamlit_app.py` |
| "Update Google Sheet now" button | removed (no internet from Snowsight without an external access integration); "Open Google Sheet" link kept |

KPIs, Success and Error tabs, the xlsx download and the tenant PDF are the same.

## Deploy

**Snowsight UI:** Projects > Streamlit > + Streamlit App (pick database, schema, warehouse),
then in the editor replace the code with `streamlit_app.py`, add the `utils/` files and
`environment.yml` from the file panel, or add the packages via the Packages menu
(openpyxl, reportlab, matplotlib).

**SQL:** fill the placeholders in `deploy.sql`, upload the files to the stage, run the
`create streamlit`.

**CLI:** `snow streamlit deploy --replace --database <APP_DB> --schema <APP_SCHEMA>`.

The app runs as its owner role, so that role needs SELECT on the tables listed in `deploy.sql`.
If a package version isn't available in your account, change `streamlit=1.39.0` in
`environment.yml` to a version Snowsight offers (1.36 or newer, needed for stacked bar charts).
