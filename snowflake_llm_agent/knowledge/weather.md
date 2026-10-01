---
title: "Table: prod_access.mda_reports.weather"
description: >
  Weather and sea conditions the vessel observed during each reporting period —
  wind, waves, swell, sea and air conditions, and current.
mode: ambient
---

```yaml
table:
  name: weather
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: One row per report.
  primary_key: [REPORT_ID]
  columns:
    - name: CUSTOMER_NAME
      type: TEXT
      description: "The name of the customer this report belongs to."
    - name: DATA_SOURCE
      type: TEXT
      description: "The source from where the noon reports are received."
    - name: REPORT_ID
      type: TEXT
      description: "The unique ID of the report this record belongs to, and the foreign key to the reports table."
    - name: EXTERNAL_ID
      type: TEXT
      description: "A unique identifier for this record from the upstream source system."
    - name: UPDATED_AT
      type: TIMESTAMP_TZ
      description: "The timestamp when this record was last updated in our database. Do not use for filtering."
    - name: WIND_FORCE
      type: FLOAT
      description: "The raw wind force value as observed and reported by the vessel for this report."
    - name: WIND_DIRECTION
      type: NUMBER
      description: "The true direction from which the wind is blowing, in degrees."
    - name: WAVE_HEIGHT
      type: FLOAT
      description: "The wave height for this report, in meters."
    - name: WAVE_DIRECTION
      type: NUMBER
      description: "The direction from which the primary waves are coming, in degrees."
    - name: WAVE_LENGTH
      type: FLOAT
      description: "The wave length for this report, in meters."
    - name: CURRENT_DIRECTION
      type: NUMBER
      description: "The direction toward which the sea current is flowing, in degrees."
    - name: current
      type: FLOAT
      description: "The speed of the sea current. CURRENT is a reserved word — always double-quote the column name in SQL, e.g. SELECT \"current\" FROM ... or w.\"current\"."
    - name: WATER_TEMPERATURE
      type: FLOAT
      description: "The temperature of the sea water at the surface, in degrees Celsius."
    - name: AIR_TEMPERATURE
      type: FLOAT
      description: "The ambient air temperature at the time of the report, in degrees Celsius."
    - name: SWELL_HEIGHT
      type: FLOAT
      description: "The height of the ocean swell in meters."
    - name: SWELL_DIRECTION
      type: FLOAT
      description: "The direction from which the swell is coming, in degrees."
    - name: SWELL_PERIOD
      type: FLOAT
      description: "The time between successive swell wave crests."
    - name: WATER_DENSITY
      type: FLOAT
      description: "The density of the sea water."
    - name: BEAUFORT
      type: VARIANT
      description: "The wind force on the standardised Beaufort scale."
    - name: TRUE_WIND_SPEED
      type: VARIANT
      description: "The actual wind speed corrected for vessel motion."
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: one_to_one
```
