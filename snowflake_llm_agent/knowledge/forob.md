---
title: "Table: prod_access.mda_reports.forob"
description: >
  Fuel Oil Remaining On Board (ROB) at the time of each report.
mode: ambient
---

```yaml
table:
  name: forob
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Multiple rows per report — one per fuel type, batch, tank, and engine type.
  primary_key: [REPORT_ID, FUEL_TYPE, BATCH_NAME, TANK, ENGINE_TYPE]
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
    - name: FOROB_AS_OF_DATE
      type: TIMESTAMP_TZ
      description: "The exact date and time at which the fuel oil remaining on board (ROB) snapshot was taken, in UTC."
    - name: FUEL_TYPE
      type: TEXT
      description: "The type or grade of fuel for this ROB entry."
      example: ["VLSFO", "MGO", "LNG"]
    - name: ROB
      type: FLOAT
      description: "The quantity of this fuel type remaining on board at the time of the report."
    - name: SLUDGE_QTY
      type: FLOAT
      description: "The quantity of oil sludge (waste residue from fuel purification) on board at the time of the report."
    - name: UNIT
      type: TEXT
      description: "The unit of measurement for the ROB value."
      example: ["mt", "l"]
    - name: PREV_ROB
      type: FLOAT
      description: "The remaining on board quantity of this fuel type from the previous report."
    - name: BATCH_ID
      type: TEXT
      description: "A unique identifier for the specific fuel batch this ROB entry relates to."
      example: ["171ve9c-wwx-1f125a8a-bd78-6e00-8ffd-7dc922ecd9b7"]
    - name: TANK
      type: TEXT
      description: "The name or identifier of the specific tank holding this fuel."
      example: ["tank1", "tank2", "tank4"]
    - name: FUEL_GRADE
      type: TEXT
      description: "A more detailed fuel grade or specification classification."
      example: ["DMA", "RMG"]
    - name: ENGINE_TYPE
      type: TEXT
      description: "The type of engine or machinery this fuel is designated for."
      example: ["MAIN", "AUX", "BOILER"]
    - name: BATCH_NAME
      type: TEXT
      description: "The name of the fuel batch."
      example: ["3", "HSFO 11/2025", "0240702-25120034"]
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
```
