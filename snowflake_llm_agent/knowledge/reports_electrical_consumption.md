---
title: "Table: prod_access.mda_reports.reports_electrical_consumption"
description: >
  Electrical energy consumption broken down by individual electrical consumer per reporting period.
mode: ambient
---

```yaml
table:
  name: reports_electrical_consumption
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Multiple rows per report — one per electrical consumer.
  primary_key: [REPORT_ID, CONSUMER]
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
      description: "The date and time as of which this electrical consumption figure is reported."
    - name: CONSUMER
      type: TEXT
      description: "The name or label of the electrical consumer."
      example: ["CRANES 1", "AUXILIARYENGINES 1", "PUMPS 8", "REEFERS 1"]
    - name: UNIT
      type: TEXT
      description: "The unit of measurement for the electrical consumption value, typically 'kWh'."
    - name: CONSUMPTION
      type: FLOAT
      description: "The quantity of electrical energy consumed by this specific consumer during the reporting period."
    - name: CONSUMER_CUSTOM_NAME
      type: TEXT
      description: "The custom name for the electrical consumer, as entered on the report."
      example: ["Aux Eng No.1", "Cargo Comp. #3", "DAIHATSU 5DC-17 - 1"]
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
```
