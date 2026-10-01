---
title: "Table: prod_access.mda_reports.operating_condition_info"
description: >
  The detailed record of a vessel's operating conditions (navigational states) — the
  operating conditions that occurred during a reporting period (e.g. manoeuvring, canal
  transit, at berth), each as its own window with a start and end time based on the
  consumption period.
mode: ambient
---

```yaml
table:
  name: operating_condition_info
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Zero or more rows per report — one per condition window. A report may have no operating-condition records at all, in which case it does not appear in this table.
  primary_key: [REPORT_ID, OPERATING_CONDITION_ID]
  columns:
    - name: CUSTOMER_NAME
      type: TEXT
      description: "The name of the customer this report belongs to."
    - name: DATA_SOURCE
      type: TEXT
      description: "The source from where the noon reports are received."
    - name: REPORT_ID
      type: TEXT
      description: "The unique ID of the report this row belongs to, and the foreign key to the reports table."
    - name: EXTERNAL_ID
      type: TEXT
      description: "A unique identifier for this record from the upstream source system."
    - name: UPDATED_AT
      type: TIMESTAMP_TZ
      description: "The timestamp when this record was last updated in our database. Do not use for filtering."
    - name: OPERATING_CONDITION
      type: TEXT
      description: "The primary operational state of the vessel for this condition window (navigation state)."
      example: ["AT_ANCHOR", "AT_BERTH", "MANOEUVRING", "CANAL_TRANSIT", "DRIFTING"]
    - name: PERIOD_START_GMT
      type: TIMESTAMP_TZ
      description: "The start date and time of this operating condition window, in UTC."
      example: ["2025-04-27 11:42:00.000 +0000"]
    - name: PERIOD_END_GMT
      type: TIMESTAMP_TZ
      description: "The end date and time of this operating condition window, in UTC."
      example: ["2025-04-28 05:00:00.000 +0000"]
    - name: DISTANCE
      type: FLOAT
      description: "The distance, in nautical miles, covered during this specific operating condition window."
    - name: ASSOCIATED_ACTIVITY
      type: VARIANT
      description: "A JSON array of secondary activities occurring alongside the primary operating condition giving more detailed view."
      example:
        - ["CARGO_DISCHARGING"]
        - ["AWAITING_ORDERS", "BUNKERING"]
        - ["AWAITING_ORDERS", "CARGO_DISCHARGING"]
        - ["CARGO_DISCHARGING", "CARGO_LOADING"]
        - ["CARGO_STOPPAGE"]
    - name: OPERATING_CONDITION_ID
      type: TEXT
      description: "A unique identifier for this operating condition record."
    - name: CONDITION_EVENT_START_GMT
      type: TIMESTAMP_TZ
      description: "The start timestamp of the condition event, in UTC. May differ slightly from PERIOD_START_GMT."
    - name: LATITUDE
      type: FLOAT
      description: "The vessel's latitude at the start of this operating condition window."
    - name: LONGITUDE
      type: FLOAT
      description: "The vessel's longitude at the start of this operating condition window."
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
    - target: consumption
      join: REPORT_ID = consumption.REPORT_ID and OPERATING_CONDITION_ID = consumption.OPERATING_CONDITION_ID
      type: one_to_many
    - target: equipment_consumption
      join: REPORT_ID = equipment_consumption.REPORT_ID and OPERATING_CONDITION_ID = equipment_consumption.OPERATING_CONDITION_ID
      type: one_to_many
```
