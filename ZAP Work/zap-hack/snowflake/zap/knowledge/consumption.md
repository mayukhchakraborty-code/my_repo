---
title: "Table: prod_access.mda_reports.consumption"
description: >
  Aggregated Fuel consumed by a vessel during each reporting period, broken down by fuel type and engine type (e.g. VLSFO on MAIN, MGO on AUX). Captures how much of each fuel was burned by each engine, used to analyse consumption patterns and totals per report.
mode: ambient
---

```yaml
table:
  name: consumption
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Multiple rows per report — one per fuel type, engine type, tank, batch, and operating condition. Aggregate before joining to reports to avoid row multiplication.
  primary_key: [REPORT_ID, ENGINE_TYPE, FUEL_TYPE, BATCH_NAME, TANK, OPERATING_CONDITION_ID, IS_CONSUMPTION_INSIDE_ECA]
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
    - name: FUEL_TYPE
      type: TEXT
      description: "The type of the fuel consumed."
      example: ["VLSFO", "MGO", "LNG", "LUBE_OIL", "LOW_CYLINDER_OIL"]
    - name: UNIT
      type: TEXT
      description: "The unit of measurement for the consumption value."
      example: ["mt", "l"]
    - name: ENGINE_TYPE
      type: TEXT
      description: "The type of machinery consuming the fuel."
      example: ["MAIN", "AUX", "BOILER", "POWERPACKS"]
    - name: CONSUMPTION
      type: FLOAT
      description: "The total quantity of fuel consumed by the specified engine type during the reporting period."
    - name: LCV_VALUE
      type: FLOAT
      description: "The Lower Calorific Value (LCV) of the fuel, in kJ/kg. Represents the usable energy content of the fuel."
    - name: SULPHUR_PERCENT
      type: FLOAT
      description: "The sulphur content of the fuel, expressed as a percentage by weight."
    - name: ME_SFOC
      type: FLOAT
      description: "Main Engine Specific Fuel Oil Consumption. A key efficiency metric measuring how much fuel is consumed per unit of power output."
    - name: CO2_CONVERSION_FACTOR
      type: FLOAT
      description: "The IMO carbon factor (Cf) for this fuel type, used to convert fuel consumption into CO₂ emissions for regulatory reporting."
    - name: CONSUMPTION_VALUE_IN_ICE
      type: FLOAT
      description: "The portion of the total fuel consumption attributable to sailing in ice conditions."
    - name: DENSITY
      type: FLOAT
      description: "The density of the fuel, in kg/m³."
    - name: VISCOSITY
      type: FLOAT
      description: "The viscosity of the fuel."
    - name: OPERATING_CONDITION
      type: TEXT
      description: "The primary operational state of the vessel for this condition window (navigation state) under which this fuel was consumed."
      example: ["CANAL_TRANSIT", "MANOEUVRING", "AT_ANCHOR"]
    - name: OPERATING_CONDITION_ID
      type: TEXT
      description: "The identifier of the operating condition under which this fuel was consumed. Not every report records the operating condition, so this may be empty — in those cases the fuel was still consumed, but the vessel did not report the operating condition it was in, and there will be no matching entry in operating_condition_info table."
    - name: SLUDGE_INCINERATED_QTY
      type: FLOAT
      description: "The quantity of oil sludge incinerated during the reporting period."
    - name: BATCH_ID
      type: TEXT
      description: "A unique identifier for the specific fuel batch that was consumed."
      example: ["15hw1sq-wwx-1f094bfc-41c5-61a3-b58b-0d8a7f3afb96"]
    - name: TANK
      type: TEXT
      description: "The name of the tank from which the fuel was consumed."
      example: ["tank3", "tank4", "tank6"]
    - name: FUEL_GRADE
      type: TEXT
      description: "A more detailed fuel grade or specification classification."
      example: ["RME", "RMG", "DMA"]
    - name: BASED_ON_FLOW_METER_READING
      type: BOOLEAN
      description: "A flag indicating whether this consumption figure is based on a direct flow meter reading rather than a tank sounding calculation."
    - name: BATCH_NAME
      type: TEXT
      description: "The name of the fuel batch."
      example: ["VLBC/GET/25/00211SFO", "2023-0003258", "SB 1992B"]
    - name: IS_CONSUMPTION_INSIDE_ECA
      type: BOOLEAN
      description: "A flag indicating whether this fuel consumption occurred while the vessel was inside an Emission Control Area (ECA)."
      example: [TRUE, FALSE]
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
    - target: operating_condition_info
      join: OPERATING_CONDITION_ID = operating_condition_info.OPERATING_CONDITION_ID
      type: many_to_one
```
