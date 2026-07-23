# Column Mapping Guide

This guide explains how to map your customer's actual Snowflake column names to the standardized validation field names used in dbt tests.

## What is Column Mapping?

Your Snowflake table `stg_vessel_reports_hapag` contains columns with customer-specific names. The dbt validation tests expect standardized field names.

**Example:**
- Customer's table has column: `REPORT_IDENTIFIER` 
- Validation tests expect: `report_id`
- You map this in `dbt_project.yml` under `vars.column_mappings`

## How to Find Your Column Names

1. **Query your Snowflake table:**
   ```sql
   SELECT * FROM dev_playground.hapag_lloyd_test.stg_vessel_reports_hapag LIMIT 1;
   ```

2. **Note all column names** returned (e.g., `REPORT_ID`, `VESSEL_IMO`, etc.)

3. **Fill in the mappings below**

## Mapping Template

Edit `dbt_project.yml` and update the `vars.column_mappings` section with your actual column names:

```yaml
vars:
  column_mappings:
    # Identity
    report_id: "REPORT_ID"                        # Your actual column name
    vessel_imo: "VESSEL_IMO"
    row_number: "ROW_NUMBER"

    # Reporting Period
    report_type: "REPORT_TYPE"
    start_date_time_utc: "START_DATE_TIME_UTC"
    finish_date_time_utc: "FINISH_DATE_TIME_UTC"
    duration_hours: "DURATION_HOURS"

    # Nautical Log
    draught_fore: "DRAUGHT_FORE"
    draught_aft: "DRAUGHT_AFT"
    observed_speed: "OBSERVED_SPEED"
    logged_speed: "LOGGED_SPEED"
    course_overground: "COURSE_OVERGROUND"
    beaufort_scale: "BEAUFORT_SCALE"

    # Engine & Power
    me_running_hours: "ME_RUNNING_HOURS"
    me_estimated_power: "ME_ESTIMATED_POWER"
    rpm: "RPM"
    ae_running_hours_sum: "AE_RUNNING_HOURS"

    # Consumption
    me_consumption_total: "ME_CONSUMPTION_TOTAL"
    ae_consumption_sum: "AE_CONSUMPTION"
    boiler_consumption: "BOILER_CONSUMPTION"

    # Fuel
    hsfo_rob: "HSFO_ROB"
    vlsfo_rob: "VLSFO_ROB"

    # Port & Cargo
    voyage_number: "VOYAGE_NUMBER"
    origin_port: "ORIGIN_PORT"
    destination_port: "DESTINATION_PORT"
    cargo_weight: "CARGO_WEIGHT"
    vessel_condition: "VESSEL_CONDITION"

    # Metadata
    loaded_at: "LOADED_AT"
```

## Mapping Steps

### 1. Inspect Actual Columns
```sql
-- In Snowflake
DESCRIBE TABLE dev_playground.hapag_lloyd_test.stg_vessel_reports_hapag;
```

### 2. For Each Field Below, Enter Actual Column Name

| Validation Field | Expected in Tests | Your Column Name | Notes |
|------------------|-------------------|------------------|-------|
| `report_id` | Unique report identifier | `_____` | |
| `vessel_imo` | IMO number | `_____` | |
| `report_type` | DEPARTURE, SEA, ARRIVAL, PORT, INITIAL_ONHIRE | `_____` | |
| `start_date_time_utc` | Report start (UTC) | `_____` | |
| `finish_date_time_utc` | Report finish (UTC) | `_____` | |
| `duration_hours` | Duration in hours | `_____` | |
| `draught_fore` | Forward draft (meters) | `_____` | |
| `draught_aft` | Aft draft (meters) | `_____` | |
| `observed_speed` | Speed over ground (knots) | `_____` | |
| `logged_speed` | Speed through water (knots) | `_____` | |
| `course_overground` | Course 0-359° | `_____` | |
| `beaufort_scale` | Beaufort 0-12 | `_____` | |
| `me_running_hours` | Main engine hours | `_____` | |
| `me_estimated_power` | ME power (kW) | `_____` | |
| `rpm` | Engine RPM | `_____` | |
| `ae_running_hours_sum` | Aux engine total hours | `_____` | |
| `me_consumption_total` | Total ME fuel (MT) | `_____` | |
| `ae_consumption_sum` | Total AE fuel (MT) | `_____` | |
| `boiler_consumption` | Boiler fuel (MT) | `_____` | |
| `hsfo_rob` | HSFO remaining (MT) | `_____` | |
| `vlsfo_rob` | VLSFO remaining (MT) | `_____` | |
| `voyage_number` | Voyage ID | `_____` | |
| `origin_port` | Departure port UNLOCODE | `_____` | |
| `destination_port` | Arrival port UNLOCODE | `_____` | |
| `cargo_weight` | Cargo onboard (MT) | `_____` | |
| `vessel_condition` | LOADED, BALLAST, PARTLY_LOADED | `_____` | |
| `loaded_at` | Load timestamp | `_____` | |
| `row_number` | Batch row sequence | `_____` | Optional |

### 3. Update dbt_project.yml

Copy the mappings into `dbt_project.yml` `vars.column_mappings` section.

### 4. Test Connection

```bash
cd /Users/mayukh/Documents/My\ Repo/dbt
dbt source freshness
```

Expected output:
```
✓ source freshness verified
✓ dev_playground.hapag_lloyd_test.stg_vessel_reports_hapag is fresh
```

## Example Mapping (Hapag Lloyd)

Based on typical maritime reporting systems:

```yaml
vars:
  column_mappings:
    report_id: "REPORT_ID"
    vessel_imo: "VESSEL_IMO"
    report_type: "REPORT_TYPE"
    start_date_time_utc: "START_DATE_TIME_UTC"
    finish_date_time_utc: "FINISH_DATE_TIME_UTC"
    duration_hours: "DURATION_HOURS"
    draught_fore: "DRAUGHT_FORE"
    draught_aft: "DRAUGHT_AFT"
    observed_speed: "OBSERVED_SPEED"
    logged_speed: "LOGGED_SPEED"
    course_overground: "COURSE_OVERGROUND"
    beaufort_scale: "BEAUFORT_SCALE"
    me_running_hours: "ME_RUNNING_HOURS"
    me_estimated_power: "ME_ESTIMATED_POWER"
    rpm: "RPM"
    ae_running_hours_sum: "AE_RUNNING_HOURS_SUM"
    me_consumption_total: "ME_CONSUMPTION_TOTAL"
    ae_consumption_sum: "AE_CONSUMPTION_SUM"
    boiler_consumption: "BOILER_CONSUMPTION"
    hsfo_rob: "HSFO_ROB"
    vlsfo_rob: "VLSFO_ROB"
    voyage_number: "VOYAGE_NUMBER"
    origin_port: "ORIGIN_PORT"
    destination_port: "DESTINATION_PORT"
    cargo_weight: "CARGO_WEIGHT"
    vessel_condition: "VESSEL_CONDITION"
    loaded_at: "LOADED_AT"
    row_number: "ROW_NUMBER"
```

## Questions?

If a column doesn't exist in your table:
- Leave it unmapped (dbt will handle nulls gracefully)
- Or set to a placeholder if required by tests
- Document in your dbt `sources.yml` which fields are optional

## Next Steps After Mapping

1. ✓ Fill in column mappings in `dbt_project.yml`
2. ✓ Update `profiles.yml` with your Snowflake credentials
3. ✓ Run: `dbt source freshness`
4. ✓ Run: `dbt run -s staging` (build stg_noon_reports)
5. → Ready for Phase 2: 550 validation rules extraction
