---
title: "Table: prod_access.mda_reports.navigation"
description: >
  Navigational data per report — the vessel's speed, position, draft, course, and pitch
  during the reporting period.
mode: ambient
---

```yaml
table:
  name: navigation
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
      description: "The unique ID of the report this row belongs to, and the foreign key to the reports table."
    - name: EXTERNAL_ID
      type: TEXT
      description: "A unique identifier for this record from the upstream source system."
    - name: UPDATED_AT
      type: TIMESTAMP_TZ
      description: "The timestamp when this record was last updated in our database. Do not use for filtering."
    - name: TIME_SAILING
      type: FLOAT
      description: "The number of hours the vessel was underway (steaming) during the reporting period."
    - name: SPEED_OVER_GROUND
      type: FLOAT
      description: "The vessel's speed relative to a fixed point on the earth, in knots."
    - name: SPEED_THROUGH_WATER
      type: FLOAT
      description: "The vessel's speed relative to the water surface, in knots. Measured by the speed log. The difference between SOG and STW indicates the effect of sea currents."
    - name: DRAFT_AFTER
      type: FLOAT
      description: "The vessel's draft at the stern (aft) — the vertical distance from the waterline down to the keel, in meters."
    - name: DRAFT_FORE
      type: FLOAT
      description: "The vessel's draft at the bow (fore) — the vertical distance from the waterline down to the keel, in meters."
    - name: LONGITUDE
      type: FLOAT
      description: "The vessel's east-west geographic coordinate at the time of the report, in decimal degrees."
    - name: LATITUDE
      type: FLOAT
      description: "The vessel's north-south geographic coordinate at the time of the report, decimal degrees."
    - name: COURSE
      type: FLOAT
      description: "The vessel's course over ground (direction of travel) in degrees, measured clockwise from true north. Can also be termed as heading."
    - name: REMAINING_DISTANCE_TO_PILOT_STATION
      type: VARIANT
      description: "The remaining distance, in nautical miles, to the next pilot boarding station."
    - name: AVERAGE_PITCH_ANGLE
      type: FLOAT
      description: "The average fore-and-aft rocking motion of the vessel (pitch), in degrees, during the reporting period."
    - name: AVERAGE_ROLL_ANGLE
      type: FLOAT
      description: "The average side-to-side rocking motion of the vessel (roll), in degrees, during the reporting period."
    - name: MAX_PITCH_ANGLE
      type: FLOAT
      description: "The maximum pitch angle, in degrees, recorded during the reporting period."
    - name: MAX_ROLL_ANGLE
      type: FLOAT
      description: "The maximum roll angle, in degrees, recorded during the reporting period."
    - name: SPEED_IMPACT_BY_CURRENT
      type: FLOAT
      description: "The speed gain or loss, in knots, attributable to sea currents — the difference between speed over ground and speed through water."
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
```
