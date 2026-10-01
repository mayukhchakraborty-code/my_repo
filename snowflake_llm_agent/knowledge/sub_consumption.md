---
title: "Table: prod_access.mda_reports.sub_consumption"
description: >
  Fuel consumption attributed to specific sub-consumers within a reporting period — e.g.
  cargo refrigeration, inert gas generation, tank cleaning, or scrubber operation.
mode: ambient
---

```yaml
table:
  name: sub_consumption
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Multiple rows per report — one per sub-consumer, engine type, and fuel type.
  primary_key: [REPORT_ID, ENGINE_TYPE, SUB_CONSUMER_NAME, SUB_CONSUMER_FUEL_TYPE]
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
    - name: ENGINE_TYPE
      type: TEXT
      description: "The type of machinery associated with the sub-consumer."
      example: ["MAIN", "AUX", "BOILER"]
    - name: SUB_CONSUMER_NAME
      type: TEXT
      description: "The name or identifier of the specific sub-consumer."
      example: ["reefers", "cargotransfer", "tankcleaning"]
    - name: SUB_CONSUMER_FUEL_TYPE
      type: TEXT
      description: "The type of fuel charged to this specific sub-consumer and used by the engine type."
      example: ["VLSFO", "LNG", "ULSFO"]
    - name: SUB_CONSUMER_CONSUMPTION
      type: FLOAT
      description: "The quantity of fuel attributed to this specific sub-consumer consumed by that engine type during the reporting period, in metric tons."
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
```
