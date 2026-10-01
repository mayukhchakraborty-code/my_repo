---
title: "Golden Query: Recent Noon Reports by Vessel"
description: >
  Golden query returning all noon reports for a single vessel over a recent
  window, enriched with navigation, weather, and main-engine fields. Replace
  '<tenant>' with the active tenant name (quoted) and <imo> with the numeric
  IMO (unquoted).
mode: ambient
---

```yaml
query:
  name: noon_reports_recent_by_vessel
  owner: customer-data

  question_patterns:
    - "Show me the noon reports for vessel X in last 30 days"
    - "show the noon report for a vessel"

  sql: |
    SELECT
        r.IMO,
        r.VESSEL_NAME,
        r.REPORT_ID,
        r.REPORT_TYPE,
        r.SUB_REPORT_TYPE,
        r.DATETIME_GMT,
        r.VOYAGE_NR,
        r.VESSEL_CONDITION,
        COALESCE(r.ORIGIN_PORT, r.CURRENT_PORT) AS FROM_PORT,
        r.DESTINATION_PORT,
        r.NEXT_PORT_ETA,
        r.PERIOD_DURATION_HOURS,
        n.SPEED_OVER_GROUND,
        n.SPEED_THROUGH_WATER,
        n.DRAFT_FORE,
        n.DRAFT_AFTER,
        w.WIND_FORCE,
        w.WAVE_HEIGHT,
        w.WATER_TEMPERATURE,
        w.AIR_TEMPERATURE,
        me.RPM,
        me.MAIN_ENGINE_LOADING_PERCENT,
        me.SLIP_PERCENT,
        me.POWER_FROM_TORSIOMETER
    FROM prod_access.mda_reports.reports r
    LEFT JOIN prod_access.mda_reports.navigation  n  ON n.REPORT_ID = r.REPORT_ID
    LEFT JOIN prod_access.mda_reports.weather     w  ON w.REPORT_ID = r.REPORT_ID
    LEFT JOIN prod_access.mda_reports.main_engine me ON me.REPORT_ID = r.REPORT_ID
    WHERE r.DATA_SOURCE = 'vessel_reporting'
      AND r.CUSTOMER_NAME = '<tenant>'
      AND r.IMO = <imo>
      AND r.DELETED <> TRUE
      AND DATE(r.DATETIME_GMT) >= CURRENT_DATE - <lookback_days>
    ORDER BY r.DATETIME_GMT DESC;

  filters_used:
    - table: reports
      column: DATA_SOURCE
      value: vessel_reporting
      reason: "Restricts to noon reports submitted through our own vessel reporting system."
    - table: reports
      column: DELETED
      value: false
      reason: "Excludes reports that were later deleted or marked invalid, so only valid reports are included."
```
