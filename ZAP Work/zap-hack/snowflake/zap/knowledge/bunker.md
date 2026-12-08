---
title: "Table: prod_access.mda_reports.bunker"
description: >
  Fuel bunkering events for a vessel — each instance of receiving fuel onto the
  vessel, including the fuel grade, quantity received, and supply details.
mode: ambient
---

```yaml
table:
  name: bunker
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Multiple rows per report — one per fuel type (bunker_type), batch, tank, and engine type.
  primary_key: [REPORT_ID, BUNKER_TYPE, BATCH_NAME, TANK, FUEL_LOSS_AMOUNT, FUEL_LOSS_REASON, ENGINE_TYPE]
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
      type: TIMESTAMP_NTZ
      description: "The timestamp when this record was last updated in our database."
    - name: BUNKER_TYPE
      type: TEXT
      description: "The type of fuel being bunkered."
      example: ["VLSFO", "HFO", "MGO"]
    - name: AMOUNT
      type: FLOAT
      description: "Quantity of fuel received during the bunkering operation."
    - name: DENSITY
      type: FLOAT
      description: "Density of the fuel."
    - name: FUEL_TEMPERATURE
      type: FLOAT
      description: "Temperature of the fuel as it was delivered."
    - name: LCV
      type: FLOAT
      description: "The Lower Calorific Value (LCV) of the fuel, representing its net usable energy content."
    - name: ROB_AFTER_BUNKERING
      type: FLOAT
      description: "Remaining on board of this fuel type immediately after bunkering."
    - name: ROB_BEFORE_BUNKERING
      type: FLOAT
      description: "Remaining on board of this fuel type immediately before bunkering."
    - name: SULPHUR
      type: FLOAT
      description: "The sulphur content of the fuel."
    - name: VISCOCITY
      type: FLOAT
      description: "The viscosity of the fuel."
    - name: CO2CONVERSIONFACTOR
      type: FLOAT
      description: "The CO2 conversion factor (Cf) used to convert this fuel's consumption into CO2 emissions."
    - name: PERCENTAGEOFBIO
      type: FLOAT
      description: "The proportion of biofuel content within the bunkered fuel, where the fuel is a blend."
    - name: FUEL_LOSS_AMOUNT
      type: FLOAT
      description: "The quantity of fuel lost or unaccounted for during bunkering."
    - name: FUEL_LOSS_REASON
      type: TEXT
      description: "The reason given for any fuel loss."
    - name: SLUDGE_AMOUNT
      type: FLOAT
      description: "The quantity of sludge accounted during this event."
    - name: SLUDGE_LOSS_AMOUNT
      type: FLOAT
      description: "The quantity of sludge lost or unaccounted for during this event."
    - name: SLUDGE_LOSS_REASON
      type: TEXT
      description: "The reason given for any sludge loss."
    - name: IS_SOUNDING
      type: TEXT
      description: "Indicates whether the remaining on board was measured by manual tank sounding rather than a flow meter."
    - name: WELL_TO_TANK_EMISSIONS
      type: FLOAT
      description: "The well-to-tank (upstream) CO2-equivalent emissions factor for this fuel."
    - name: BATCH_ID
      type: TEXT
      description: "The identifier of the batch for this fuel delivery."
      example: ["15goblk-wwx-1f097783-2f12-66e5-94bc-2e1b9d60d7bc"]
    - name: TANK
      type: TEXT
      description: "The identifier of the tank where the fuel was received."
      example: ["tank3", "tank13", "tank14"]
    - name: SUSTAINABILITY_CERTIFICATE_RECEIVED
      type: BOOLEAN
      description: "Indicates whether a sustainability certificate was received for this fuel."
    - name: FUEL_GRADE
      type: TEXT
      description: "A more detailed fuel grade or specification classification."
      example: ["RMG", "DMA"]
    - name: BATCH_NAME
      type: TEXT
      description: "The name of the batch for this fuel delivery."
      example: ["FO 2P", "SKAW LSMGO", "2026-5642"]
    - name: PARENT_BATCH_ID
      type: TEXT
      description: "The identifier of the overarching batch that groups related batches (different fuel types or grades) from the same bunkering event."
    - name: ENGINE_TYPE
      type: TEXT
      description: "The engine type associated with this bunkering entry."
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
```
