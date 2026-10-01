---
title: "Golden Query: Idle Stay Detection"
description: >
  Golden query that derives each vessel's idle port stays by pairing arrivals
  with the next departure, and returns all stays within the window. Replace 
  '<tenant>' with the active tenant name (quoted).
mode: ambient
---

```yaml
query:
  name: noon_reports_idle_stay_detection
  owner: customer-data

  question_patterns:
    - "which vessels have been idle in port"
    - "show all idle stays in the last N days"
    - "list idle port stays per vessel"

  sql: |
    WITH port_events AS (
        SELECT
            r.IMO,
            r.REPORT_TYPE,
            COALESCE(r.CURRENT_PORT, r.ORIGIN_PORT) AS port,
            r.DATETIME_GMT                          AS event_time,
            w.WATER_TEMPERATURE,
            LEAD(r.REPORT_TYPE)       OVER (PARTITION BY r.IMO ORDER BY r.DATETIME_GMT) AS next_type,
            LEAD(r.DATETIME_GMT)      OVER (PARTITION BY r.IMO ORDER BY r.DATETIME_GMT) AS next_time,
            LEAD(w.WATER_TEMPERATURE) OVER (PARTITION BY r.IMO ORDER BY r.DATETIME_GMT) AS next_water_temp
        FROM prod_access.mda_reports.reports r
        LEFT JOIN prod_access.mda_reports.weather w
               ON w.REPORT_ID = r.REPORT_ID AND w.DATA_SOURCE = r.DATA_SOURCE
        WHERE r.DATA_SOURCE = 'vessel_reporting'
          AND r.CUSTOMER_NAME = '<tenant>'
          AND r.REPORT_TYPE IN ('ARRIVAL', 'DEPARTURE')
          AND r.DELETED <> TRUE
          AND r.DATETIME_GMT >= DATEADD('day', -<lookback_days>, CURRENT_DATE)
    )
    SELECT
        IMO,
        port,
        event_time AS arrived_at,
        CASE WHEN next_type = 'DEPARTURE' THEN next_time END AS departed_at,
        DATEDIFF('hour', event_time,
            CASE WHEN next_type = 'DEPARTURE' THEN next_time          -- stay ended
                 WHEN next_type IS NULL       THEN CURRENT_TIMESTAMP  -- ongoing stay
            END) / 24.0                                      AS idle_days,
        COALESCE(WATER_TEMPERATURE,
            CASE WHEN next_type = 'DEPARTURE' THEN next_water_temp END) AS water_temperature
    FROM port_events
    WHERE REPORT_TYPE = 'ARRIVAL'
    ORDER BY IMO, arrived_at;

  filters_used:
    - table: reports
      column: DATA_SOURCE
      value: vessel_reporting
      reason: "Restricts to noon reports submitted through our own vessel reporting system."
    - table: reports
      column: REPORT_TYPE
      value: "IN (ARRIVAL, DEPARTURE)"
      reason: "Looks only at port arrival and departure events, since these mark the start and end of a stay in port."
    - table: reports
      column: DELETED
      value: false
      reason: "Excludes reports that were later deleted or marked invalid, so only valid reports are included."
```
