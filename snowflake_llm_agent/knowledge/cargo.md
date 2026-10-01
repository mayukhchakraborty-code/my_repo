---
title: "Table: prod_access.mda_reports.cargo"
description: >
  Cargo details for the vessel as recorded on each report — weight, volume, TEUs, reefer counts, and loading/unloading time.
mode: ambient
---

```yaml
table:
  name: cargo
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Usually one row per report; a report with multiple cargo densities has one row per density.
  primary_key: [REPORT_ID, DENSITY]
  columns:
    - name: CUSTOMER_NAME
      type: TEXT
      description: "The name of the customer this report belongs to."
    - name: DATA_SOURCE
      type: TEXT
      description: "The source from where the noon reports are received."
    - name: REPORT_ID
      type: TEXT
      description: "The unique ID of the report this row belongs to."
    - name: EXTERNAL_ID
      type: TEXT
      description: "A unique identifier for this record from the upstream source system."
    - name: UPDATED_AT
      type: TIMESTAMP_TZ
      description: "The timestamp when this record was last updated in our database."
    - name: TOTAL_NUMBER_OF_REEFERS
      type: NUMBER
      description: "Total count of all refrigerated containers on board regardless of size or temperature setting."
    - name: TIME_SPENT_LOADING
      type: FLOAT
      description: "Total time spent on loading operations in port, in hours."
    - name: TIME_SPENT_UNLOADING
      type: FLOAT
      description: "Total time spent on unloading operations in port, in hours."
    - name: NUMBER_OF_CHILLED_20FT_REEFERS
      type: NUMBER
      description: "Count of 20-foot refrigerated containers set to chilled temperature."
    - name: NUMBER_OF_CHILLED_40FT_REEFERS
      type: NUMBER
      description: "Count of 40-foot refrigerated containers set to chilled temperature."
    - name: NUMBER_OF_FROZEN_20FT_REEFERS
      type: NUMBER
      description: "Count of 20-foot refrigerated containers set to frozen temperature."
    - name: NUMBER_OF_FROZEN_40FT_REEFERS
      type: NUMBER
      description: "Count of 40-foot refrigerated containers set to frozen temperature."
    - name: DEADWEIGHT_CARRIED
      type: FLOAT
      description: "Total weight carried including cargo, fuel, water, ballast, provisions, and crew, in metric tons."
    - name: VOLUME_OF_CARGO
      type: FLOAT
      description: "Total volume of cargo, in cubic meters."
    - name: NUMBER_OF_TEUS
      type: NUMBER
      description: "Total number of Twenty-foot Equivalent Units on board based on 20 feet ISO container."
    - name: CARGO_HEIGHT
      type: FLOAT
      description: "The stowage height of the cargo on board."
    - name: CHARTERER_OWN_CARGO_QUANTITY
      type: TEXT
      description: "Quantity of cargo on board owned by the charterer."
    - name: TOTAL_QUANTITY_ON_BOARD
      type: TEXT
      description: "The total quantity of cargo on board."
    - name: BILL_OF_LADING_DATE
      type: DATE
      description: "Date on the Bill of Lading."
    - name: CARGO_DESCRIPTION
      type: TEXT
      description: "Free-text description of the cargo being carried."
    - name: DENSITY
      type: FLOAT
      description: "The density of the cargo."
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
```
