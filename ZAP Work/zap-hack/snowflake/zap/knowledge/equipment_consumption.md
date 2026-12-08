---
title: "Table: prod_access.mda_reports.equipment_consumption"
description: >
  Granular level Fuel consumption attributed to a specific piece of equipment per fuel type within a reporting period. Use to attribute fuel burn to
  individual machines rather than aggregated engine types.
mode: ambient
---

```yaml
table:
  name: equipment_consumption
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Multiple rows per report — one per equipment, fuel type, engine type, and operating condition.
  primary_key: [REPORT_ID, FUEL_TYPE, ENGINE_TYPE, EQUIPMENT_NAME, EQUIPMENT_CUSTOM_NAME, OPERATING_CONDITION_ID]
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
    - name: CONSUMPTION_AS_OF_DATE
      type: TIMESTAMP_TZ
      description: "The date and time as of which this consumption figure is reported, from the source system."
    - name: UNIT
      type: TEXT
      description: "The unit of measurement for the consumption value."
      example: ["mt", "l"]
    - name: FUEL_TYPE
      type: TEXT
      description: "The type of fuel consumed by this specific equipment"
      example: ["VLSFO", "MGO", "FBO"]
    - name: ENGINE_TYPE
      type: TEXT
      description: "The type of machinery this consumption belongs to."
      example: ["MAIN", "BOILER"]
    - name: EQUIPMENT_NAME
      type: TEXT
      description: "The name for the equipment."
      example: ["MAIN ENGINE 1", "AUXILIARYBOILERS 3", "COMPOSITEBOILERS 2"]
    - name: EQUIPMENT_CUSTOM_NAME
      type: TEXT
      description: "An operator-friendly label for the equipment."
      example: ["Main Engine", "ME 1", "MAN B&W 7G80ME-C9.2"]
    - name: CONSUMPTION
      type: FLOAT
      description: "The quantity of fuel consumed by this specific equipment during the reporting period."
    - name: OPERATING_CONDITION_ID
      type: TEXT
      description: "Foreign key linking this consumption record to a specific entry in the operating_condition_info table."
      example: ["d9fd7620b0c49d079718db48084dd58d"]
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
    - target: operating_condition_info
      join: OPERATING_CONDITION_ID = operating_condition_info.OPERATING_CONDITION_ID
      type: many_to_one
```
