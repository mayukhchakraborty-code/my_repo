---
title: "Golden Query: Fuel Consumption Breakdown by Engine & Fuel Type"
description: >
  Golden query returning a vessel's fuel consumption over a recent window,
  broken down by engine type and fuel type. Replace '<tenant>' with the active
  tenant name (quoted) and <imo> with the numeric IMO (unquoted).
mode: ambient
---

```yaml
query:
  name: noon_reports_fuel_consumption_breakdown
  owner: customer-data

  question_patterns:
    - "What fuels did vessel X burn and on which engines?"
    - "Show me the fuel breakdown for this vessel"

  sql: |
    SELECT
        r.IMO,
        r.VESSEL_NAME,
        DATE(r.DATETIME_GMT)   AS REPORT_DATE,
        r.REPORT_TYPE,
        c.ENGINE_TYPE,
        c.FUEL_TYPE,
        SUM(c.CONSUMPTION)     AS TOTAL_CONSUMPTION
    FROM prod_access.mda_reports.reports r
    JOIN prod_access.mda_reports.consumption c ON c.REPORT_ID = r.REPORT_ID
    WHERE r.DATA_SOURCE = 'vessel_reporting'
      AND r.CUSTOMER_NAME = '<tenant>'
      AND r.IMO = <imo>
      AND r.DELETED <> TRUE
      AND DATE(r.DATETIME_GMT) >= CURRENT_DATE - <lookback_days>
      AND c.FUEL_TYPE NOT IN ('CYLINDER_OIL', 'LOW_CYLINDER_OIL', 'HIGH_CYLINDER_OIL', 'LUBE_OIL')
    GROUP BY DATE(r.DATETIME_GMT), r.REPORT_TYPE, c.ENGINE_TYPE, c.FUEL_TYPE
    ORDER BY report_date DESC, c.ENGINE_TYPE, c.FUEL_TYPE;

  filters_used:
    - table: reports
      column: DATA_SOURCE
      value: vessel_reporting
      reason: "Restricts to noon reports submitted through our own vessel reporting system."
    - table: reports
      column: DELETED
      value: false
      reason: "Excludes reports that were later deleted or marked invalid, so only valid reports are included."
    - table: consumption
      column: FUEL_TYPE
      value: "NOT IN (CYLINDER_OIL, LOW_CYLINDER_OIL, HIGH_CYLINDER_OIL, LUBE_OIL)"
      reason: "Excludes lubricating and cylinder oils so the figures reflect fuel actually burned, not lubrication."
```
