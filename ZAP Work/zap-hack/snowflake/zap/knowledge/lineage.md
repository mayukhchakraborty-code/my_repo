---
title: "Lineage: noon_reports domain"
description: >
  Raw, per-report data submitted by vessels — navigation, weather, main-engine and equipment readings, fuel consumption and ROB, cargo, and bunkering — at the grain of a single noon report.
mode: ambient
---

```yaml
lineage:
  domain: noon_reports

  when_to_use: >
    Use to look up the noon reports for a vessel — the readings a vessel submits
    in each report, such as navigation, weather, main-engine and equipment,
    fuel consumption and ROB, cargo, and bunkering, for specific reports,
    voyages, or date ranges.

  root_table: reports

  mandatory_filters:
    all_tables:
      - "CUSTOMER_NAME = '<tenant>'"
      - "DATA_SOURCE = 'vessel_reporting'"
    reports_only:
      - "DELETED <> TRUE"
      - "IMO = <imo>"

  date_filter_column:
    column: reports.DATETIME_GMT
    usage: "Use for all date filtering, ORDER BY, and date truncation."

  join_rules:
    - "Start from reports and apply the mandatory filters."
    - "navigation and weather are 1:1 with reports; all other children are one-to-many — aggregate to one row per REPORT_ID before joining."
    - "Always use a left join from the parent to a child table. A report may have no matching child records (e.g. a report with consumption but no operating condition), and those reports must still be kept rather than dropped."
```
