---
title: "Table: prod_access.mda_reports.main_engine"
description: >
  Main engine parameters per report — RPM, shaft power, brake power, indicated power, fuel index,
  slip, and running hours.
mode: ambient
---

```yaml
table:
  name: main_engine
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: Multiple rows per report — one per main engine.
  primary_key: [REPORT_ID, name]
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
    - name: name
      type: TEXT
      description: "The name of the main engine."
      example: ["ME 1", "Main EnginM.A.N-B&W 6S50MC-C8.2e", "Main Engine 2"]
    - name: RPM
      type: FLOAT
      description: "The average revolutions per minute (RPM) of the main engine's propeller shaft during the reporting period."
    - name: MAIN_ENGINE_OUTPUT
      type: FLOAT
      description: "The brake power output of the main engine during the reporting period, in kilowatts (kW)."
    - name: POWER_FROM_ME_INDICATOR
      type: FLOAT
      description: "The indicated power calculated from cylinder pressure indicator diagrams, in kW."
    - name: POWER_FROM_TORSIOMETER
      type: FLOAT
      description: "The shaft power measured directly by the torsiometer, in kW."
    - name: TURBO_CHARGER
      type: FLOAT
      description: "The rotational speed of the turbocharger, in RPM."
    - name: FUEL_INDEX
      type: FLOAT
      description: "It indicates (fuel rack position) physical setting of the fuel injection pumps on a main engine, which is responsible for directly controlling the volume of fuel injected per stroke. It do reflects engine load."
    - name: MAIN_ENGINE_RUNNING_HOURS
      type: FLOAT
      description: "The total number of hours the main engine was running during the reporting period."
    - name: MAIN_ENGINE_LOADING_PERCENT
      type: FLOAT
      description: "The main engine's average load expressed as a percentage of its Maximum Continuous Rating (MCR)."
    - name: ENGINE_DISTANCE
      type: FLOAT
      description: "The theoretical distance the vessel travels over the reporting period, derived strictly from main engine revolutions and propeller pitch, in nautical miles. (Usually reported using automated engine loggers.)"
    - name: PROPELLER_PITCH
      type: FLOAT
      description: "It is the distance a propeller advances in one complete 360 degree rotation assuming 0 slip. It is of 2 types- fixed speed and controllable pitch."
    - name: PROPELLER_SHAFT_GEAR_RATIO
      type: FLOAT
      description: "The gear ratio between the main engine crankshaft and the propeller shaft."
    - name: SLIP_PERCENT
      type: FLOAT
      description: "Propeller slip as a percentage — the difference between the theoretical distance the propeller should advance per revolution and the actual observed distance."
  relationships:
    - target: reports
      join: REPORT_ID = reports.REPORT_ID
      type: many_to_one
```
