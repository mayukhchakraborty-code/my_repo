---
title: "How to query the noon reports tables"
description: "Rules for using prod_access.mda_reports with the snowflake_* tools: tenant, filters, joins, row caps"
mode: ambient
---

# Using prod_access.mda_reports with the Snowflake tools

This is the guide for the noon reports data (one report per vessel per reporting period). The table documents
in this folder describe each table, and the "Golden Query" documents are tested examples to adapt.

## Rules (from the lineage and table docs)
- Always use fully-qualified names: `prod_access.mda_reports.<table>`.
- Start from `reports` (one row per REPORT_ID). Every other table joins on `REPORT_ID`.
- Mandatory filters: every table needs `CUSTOMER_NAME = '<tenant>'` and `DATA_SOURCE = 'vessel_reporting'`;
  `reports` also needs `DELETED <> TRUE` and, for a single vessel, `IMO = <imo>`.
- Filter, sort and group dates with `reports.DATETIME_GMT` only.
- `navigation` and `weather` are 1:1 with reports. All other child tables are one-to-many: aggregate to one row
  per REPORT_ID BEFORE joining, and use LEFT JOIN from reports so reports with no child rows are kept.
- In `weather`, the column `current` is a reserved word: always double-quote it as `"current"`.
- Do not use `reports.CARGO_WEIGHT` (deprecated). Use `TOTAL_CARGO_WEIGHT_ON_BOARD`.
- Fuel consumption: exclude lube and cylinder oils (CYLINDER_OIL, LOW_CYLINDER_OIL, HIGH_CYLINDER_OIL, LUBE_OIL)
  when the question is about fuel burned.

## Tenant (added for this local setup, not from the source docs)
`<tenant>` means the customer. There is no active tenant in this local ZAP, so if the user did not name a
customer, ASK which CUSTOMER_NAME to use. Do not guess and do not query across all customers.

## Tool usage
- `snowflake_runQuery` accepts ONE read-only SELECT (or WITH ... SELECT) and returns at most 100 rows unless
  `maxRows` is set (limit 1000). Aggregate in SQL instead of pulling raw rows.
- Keep queries narrow: always filter by IMO and a date window. These tables are large.
- Check exact columns with `snowflake_listTables` (database PROD_ACCESS, schema MDA_REPORTS) if unsure.
- Golden queries: replace `<tenant>` (quoted), `<imo>` (number) and `<lookback_days>` (number) with real values.
