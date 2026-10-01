---
title: "Table: prod_access.mda_reports.reports"
description: >
  Header table for all noon reports, with one row per report. Each row captures
  a single report's details: vessel, report timing, distances,
  cargo, bunkering, and the voyage number and ports as recorded on that report.
mode: ambient
---

```yaml
table:
  name: reports
  database: prod_access
  schema: mda_reports
  owner: customer-data
  grain: One row per report (one REPORT_ID per noon report).
  primary_key: [REPORT_ID]
  columns:
    - name: CUSTOMER_ID
      type: TEXT
      description: "The unique identifier of the customer this report belongs to."
    - name: CUSTOMER_NAME
      type: TEXT
      description: "The name of the customer this report belongs to."
    - name: DATA_SOURCE
      type: TEXT
      description: "The source from where the noon reports are received."
      example: ["vessel_reporting"]
    - name: REPORT_ID
      type: TEXT
      description: "The unique ID of this noon report, and the join key to all auxiliary report tables."
    - name: EXTERNAL_ID
      type: TEXT
      description: "A unique identifier for this report from the upstream source system, used for traceability."
    - name: type
      type: TEXT
      description: "The raw report type as received from the source system, before normalization to REPORT_TYPE. Use this only for source-level traceability."
      example: ["SEA", "PORT", "ARRIVAL", "DEPARTURE", "FUEL_OIL_BUNKER", "LUBE_OIL_BUNKER"]
    - name: SOURCE_DATA_ARRIVED_AT
      type: TIMESTAMP_TZ
      description: "The timestamp when the source data file or message arrived in our system. Do not use for filtering or ordering."
    - name: INGESTION_ID
      type: TEXT
      description: "A unique ID assigned by our ingestion system when the data first arrived."
    - name: UPDATED_AT
      type: TIMESTAMP_TZ
      description: "The timestamp when this report was last updated in our database."
    - name: DELETED
      type: BOOLEAN
      description: "A soft-delete flag indicating if this report has been marked as deleted or invalid."
    - name: REPORT_TYPE
      type: TEXT
      description: "The normalized report type per the Reports MDA format. Canonical field for filtering by report kind."
      example: ["AT_SEA", "ARRIVAL", "DEPARTURE", "IN_PORT", "FUEL_OIL_BUNKER", "LUBE_OIL_BUNKER"]
    - name: VOYAGE_NR
      type: TEXT
      description: "The voyage number this vessel was on at the time of the noon report."
      example: ["25700", "26602"]
    - name: IMO
      type: NUMBER
      description: "The vessel's unique 7-digit International Maritime Organization number."
      example: [9721748]
    - name: DATETIME_GMT
      type: TIMESTAMP_TZ
      description: "The date and time of the report in UTC. This is the canonical timestamp — use for all filtering, ORDER BY, and date truncation."
      example: ["2026-05-21 14:00:00.000 +0000"]
    - name: DATETIME_LOCAL
      type: TIMESTAMP_TZ
      description: "The date and time of the report in the vessel's local time zone."
      example: ["2026-05-21 12:00:00.000 -0200"]
    - name: PERIOD_START_GMT
      type: TIMESTAMP_TZ
      description: "The start time of the reporting period in GMT."
      example: ["2026-05-20 14:00:00.000 +0000"]
    - name: PERIOD_END_GMT
      type: TIMESTAMP_TZ
      description: "The end time of the reporting period in GMT."
      example: ["2026-05-21 14:00:00.000 +0000"]
    - name: VESSEL_CONDITION
      type: TEXT
      description: "The loading condition of the vessel for this report."
      example: ["Ballast", "Laden"]
    - name: CARGO_WEIGHT
      type: FLOAT
      description: "DEPRECATED — no longer used. Do not use in queries. (Historically: total weight of cargo on board, in metric tons.)"
    - name: DWT
      type: NUMBER
      description: "Deadweight Tonnage — the vessel's design capacity for carrying weight (cargo, fuel, stores, ballast), in metric tons."
    - name: LOGGED_DISTANCE
      type: FLOAT
      description: "The distance traveled as measured by the vessel's speed log during the reporting period."
    - name: OBSERVED_DISTANCE
      type: FLOAT
      description: "The distance between the vessel's start and end positions calculated from GPS coordinates."
    - name: ORIGIN_PORT
      type: TEXT
      description: "The port the vessel departed from on this voyage leg."
      example: ["Point Comfort", "Lome", "Dardanelles Straits"]
    - name: ORIGIN_PORT_UNLO_CODE
      type: TEXT
      description: "The UN/LOCODE standardized location code for the origin port."
    - name: DESTINATION_PORT
      type: TEXT
      description: "The port the vessel is heading to on this voyage leg."
      example: ["Algeciras", "Gebze", "Houston - Texas City"]
    - name: DESTINATION_PORT_UNLO_CODE
      type: TEXT
      description: "The UN/LOCODE standardized location code for the destination port."
    - name: DESTINATION_PORT_PURPOSE
      type: TEXT
      description: "The purpose of the vessel's call at the destination port."
      example: ["LOADING", "DISCHARGING", "BUNKERING"]
    - name: CURRENT_PORT
      type: TEXT
      description: "The name of the port where the vessel is located at the time of the report."
      example: ["Algeciras", "Point Comfort"]
    - name: CURRENT_PORT_UNLO_CODE
      type: TEXT
      description: "The UN/LOCODE standardized location code for the current port."
    - name: CURRENT_PORT_PURPOSE
      type: TEXT
      description: "The purpose of the call at the current port."
      example: ["LOADING", "ANCHORAGE", "AWAITING_ORDERS"]
    - name: TIME_SPENT_AT_ANCHOR
      type: FLOAT
      description: "Time, in hours, spent at anchor during the reporting period."
    - name: TIME_SPENT_IN_ICE
      type: FLOAT
      description: "Time, in hours, spent navigating in ice conditions during the reporting period."
    - name: TIME_SPENT_MANOEUVERING
      type: FLOAT
      description: "Time, in hours, spent manoeuvring (e.g. approaching or leaving berth) during the reporting period."
    - name: TIME_SPENT_DRIFTING
      type: FLOAT
      description: "Time, in hours, spent drifting (engines off, no headway) during the reporting period."
    - name: SPEED_LOG_WORKING
      type: BOOLEAN
      description: "A flag indicating whether the vessel's speed log was functioning correctly during the reporting period."
    - name: PERIOD_DURATION_HOURS
      type: FLOAT
      description: "The total duration of the reporting period in hours, from PERIOD_START_GMT to PERIOD_END_GMT."
      example: [24, 8.3, 14.3]
    - name: WATER_COVERED_IN_ICE
      type: BOOLEAN
      description: "A flag indicating whether the sea surface was covered in ice during the reporting period."
    - name: DISTANCE_IN_ICE
      type: NUMBER
      description: "The distance, in nautical miles, traveled through ice conditions during the reporting period."
    - name: REPORT_MODE
      type: TEXT
      description: "The mode of report creation and transmission."
      example: ["Online", "Offline"]
    - name: OPERATING_CONDITION
      type: TEXT
      description: "A single summary of the vessel's sailing state at the time of this report, reflecting the report as a whole rather than the individual operating-condition windows within the period."
      example: ["SUPER SLOW STEAMING", "NORMAL SAILING", "BERTHING"]
    - name: SUB_OPERATING_CONDITION
      type: TEXT
      description: "A further detail of the report-level OPERATING_CONDITION summary, refining that single per-report sailing state rather than the individual operating-condition windows within the period."
      example: ["CONSTANT SPEED", "CONSTANT RPM", "CONSTANT POWER", "AWAITING ORDERS", "CARGO OPERATIONS", "DISCHARGING"]
    - name: SUB_REPORT_TYPE
      type: TEXT
      description: "A more specific sub-classification of the report within its REPORT_TYPE."
      example: ["DRY_DOCKING", "LNG_CARGO_LOADING", "UNDERWATER_INSPECTION"]
    - name: VOYAGE_NUMBER_FROM_REPORT
      type: TEXT
      description: "The voyage number exactly as entered by the vessel in the source report."
    - name: SHIP_TO_SHIP_OPERATION
      type: TEXT
      description: "Indicates whether a Ship-to-Ship (STS) cargo transfer operation is in progress during this reporting period."
    - name: TOTAL_CARGO_WEIGHT_ON_BOARD
      type: FLOAT
      description: "The total weight of cargo on board at the time of the report, in metric tons."
    - name: BUNKER_DELIVERY_NUMBER
      type: TEXT
      description: "The unique reference number from the Bunker Delivery Note (BDN) for this bunkering event."
    - name: BUNKER_DELIVERY_DATE
      type: DATE
      description: "The date recorded on the Bunker Delivery Note (BDN)."
    - name: BUNKERING_PORT
      type: TEXT
      description: "The name of the port where the bunkering operation took place."
    - name: CONDITION_PORT_STAY_REASON
      type: TEXT
      description: "The reason for the vessel's stay in port."
      example: ["TRANSIT", "SHIP_TO_SHIP", "BUNKERING"]
    - name: START_DATE_LOCAL_TIME
      type: TIMESTAMP_TZ
      description: "The start date and time of the reporting period in the vessel's local time zone."
      example: ["2026-05-20 12:00:00.000 -0200"]
    - name: SOURCE_ID
      type: TEXT
      description: "The identifier of this report's record in the source system."
    - name: ESTIMATED_TIME_DEPARTURE_FROM_BERTH_DATE
      type: TEXT
      description: "The estimated date and time of departure from the current berth."
    - name: VOYAGER_INSTRUCTION
      type: TEXT
      description: "Specific voyage instructions issued to the vessel by the operator or charterer."
      example: ["SpeedThroughWater", "CpSpeedAndConsumption", "FullSpeed"]
    - name: INSTRUCTED_SPEED
      type: TEXT
      description: "The vessel speed instructed by the charterer or operator, in knots."
    - name: INSTRUCTED_RPM
      type: TEXT
      description: "The main engine RPM instructed by the charterer or operator."
    - name: INSTRUCTED_FUELCONSUMPTION_PER_24HOURS
      type: TEXT
      description: "The maximum daily fuel consumption instructed by the charterer or operator, in MT/day."
    - name: FRESH_WATER_REMAINING_ON_BOARD
      type: FLOAT
      description: "The total quantity of fresh water on board at the time of the report, in metric tons."
    - name: BALLAST_WATER_QUANTITY
      type: FLOAT
      description: "The total quantity of ballast water on board, in metric tons."
    - name: REMARKS
      type: TEXT
      description: "A free-text field for any additional comments, notes, or observations from the vessel's master."
    - name: CAPTAIN_NAME
      type: TEXT
      description: "The name of the vessel's Captain (Master)."
    - name: CHIEF_ENGINEER
      type: TEXT
      description: "The name of the vessel's Chief Engineer."
    - name: REMAINING_DISTANCE_TO_EOSP
      type: FLOAT
      description: "The remaining distance, in nautical miles, to the End of Sea Passage (EOSP) waypoint."
    - name: CONDITION_ETD
      type: TEXT
      description: "The estimated time of departure from the current port."
    - name: IS_DQT_VALID
      type: TEXT
      description: "A flag indicating whether the Data Quality Test (DQT) for this report passed validation."
    - name: VESSEL_NAME
      type: TEXT
      description: "The name of the vessel."
    - name: APP_VERSION_NUMBER
      type: TEXT
      description: "The version of the software or application used to create the report."
    - name: OUTSIDE_PORT_LIMIT
      type: BOOLEAN
      description: "A flag indicating whether the vessel is currently outside the official port limits."
    - name: NEXT_PORT_FOR_ORDER
      type: BOOLEAN
      description: "A flag indicating whether the vessel is proceeding to the next port to await further orders."
    - name: NEXT_PORT_ETA
      type: TIMESTAMP_TZ
      description: "The Estimated Time of Arrival (ETA) at the next port of call, in UTC."
    - name: OFF_HIRE_REASON
      type: TEXT
      description: "If the vessel is off-hire, the reason for the off-hire period."
    - name: PORT_LATITUDE
      type: FLOAT
      description: "The latitude of the vessel's position when in port."
    - name: PORT_LONGITUDE
      type: FLOAT
      description: "The longitude of the vessel's position when in port."
    - name: DISPLACEMENT
      type: FLOAT
      description: "The total weight of water displaced by the vessel, in metric tons."
    - name: CONSUMPTION_IS_SYNTHETIC
      type: BOOLEAN
      description: "A flag indicating whether the consumption data for this report is synthetic or estimated rather than directly reported by the vessel."
    - name: DISTANCE_IS_SYNTHETIC
      type: BOOLEAN
      description: "A flag indicating whether the distance data for this report is synthetic or estimated rather than directly reported by the vessel."
    - name: ZN_UPDATED_AT
      type: TIMESTAMP_TZ
      description: "The timestamp when this record was last updated in the Reports MDA system."
    - name: PERFORMANCE_CODE
      type: TEXT
      description: "A classification code that categorizes the vessel's trading or operational context."
      example: ["21--DPP Trading", "8--Approaches to ports / Canals."]
    - name: VESSEL_ECA_POSITION
      type: TEXT
      description: "The vessel's current position status relative to an Emission Control Area (ECA) zone."
      example: ["FULLY_WITHIN", "FULLY_OUTSIDE", "ENTERING"]
    - name: ENTERED_ECA_GMT
      type: TIMESTAMP_TZ
      description: "The date and time, in UTC, when the vessel entered an Emission Control Area (ECA)."
    - name: EXITED_ECA_GMT
      type: TIMESTAMP_TZ
      description: "The date and time, in UTC, when the vessel exited an Emission Control Area (ECA)."
    - name: DURATION_IN_ECA_HOURS
      type: FLOAT
      description: "The total time, in hours, the vessel spent inside an Emission Control Area during this reporting period."
```
