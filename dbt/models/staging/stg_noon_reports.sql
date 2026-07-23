{{
  config(
    materialized='view',
    tags=['staging', 'tier1'],
    description='Normalizes raw noon reports to standard validation schema'
  )
}}

-- This staging model normalizes customer column names to standard validation fields
-- Column mappings defined in dbt_project.yml under vars.column_mappings

WITH source_data AS (
  SELECT
    -- Identity
    {{ var('column_mappings.report_id') }} as report_id,
    {{ var('column_mappings.vessel_imo') }} as vessel_imo,
    {{ var('column_mappings.row_number') }} as row_number,

    -- Reporting period
    {{ var('column_mappings.report_type') }} as report_type,
    {{ var('column_mappings.start_date_time_utc') }} as start_date_time_utc,
    {{ var('column_mappings.finish_date_time_utc') }} as finish_date_time_utc,
    {{ var('column_mappings.duration_hours') }} as duration_hours,

    -- Nautical
    {{ var('column_mappings.draught_fore') }} as draught_fore,
    {{ var('column_mappings.draught_aft') }} as draught_aft,
    {{ var('column_mappings.observed_speed') }} as observed_speed,
    {{ var('column_mappings.logged_speed') }} as logged_speed,
    {{ var('column_mappings.course_overground') }} as course_overground,
    {{ var('column_mappings.beaufort_scale') }} as beaufort_scale,

    -- Engine & Power
    {{ var('column_mappings.me_running_hours') }} as me_running_hours,
    {{ var('column_mappings.me_estimated_power') }} as me_estimated_power,
    {{ var('column_mappings.rpm') }} as rpm,
    {{ var('column_mappings.ae_running_hours_sum') }} as ae_running_hours_sum,

    -- Consumption
    {{ var('column_mappings.me_consumption_total') }} as me_consumption_total,
    {{ var('column_mappings.ae_consumption_sum') }} as ae_consumption_sum,
    {{ var('column_mappings.boiler_consumption') }} as boiler_consumption,

    -- Fuel ROB
    {{ var('column_mappings.hsfo_rob') }} as hsfo_rob,
    {{ var('column_mappings.vlsfo_rob') }} as vlsfo_rob,

    -- Port & Cargo
    {{ var('column_mappings.voyage_number') }} as voyage_number,
    {{ var('column_mappings.origin_port') }} as origin_port,
    {{ var('column_mappings.destination_port') }} as destination_port,
    {{ var('column_mappings.cargo_weight') }} as cargo_weight,
    {{ var('column_mappings.vessel_condition') }} as vessel_condition,

    -- Metadata
    {{ var('column_mappings.loaded_at') }} as loaded_at,
    CURRENT_TIMESTAMP() as processed_at
  FROM {{ source('raw_maritime', 'stg_vessel_reports_hapag') }}
)

SELECT
  *,
  -- Window functions for multi-report validations
  LAG(finish_date_time_utc) OVER (PARTITION BY vessel_imo ORDER BY finish_date_time_utc) as prev_finish_date_time_utc,
  LAG(draught_fore) OVER (PARTITION BY vessel_imo ORDER BY finish_date_time_utc) as prev_draught_fore,
  LAG(me_consumption_total) OVER (PARTITION BY vessel_imo ORDER BY finish_date_time_utc) as prev_me_consumption,
  LAG(report_type) OVER (PARTITION BY vessel_imo ORDER BY finish_date_time_utc) as prev_report_type
FROM source_data
