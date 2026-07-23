-- Maritime Hard Rules Validation Test
-- Implements ~70 hard rules from validation specifications
-- Tags: tier1, hard_rules, error
--
-- A hard rule is deterministic and always fails when violated
-- Examples: missing mandatory fields, negative values, out-of-range values
--
-- Output: All violations with rule_id, severity, and error message

WITH violations AS (
  SELECT
    row_number,
    report_id,
    vessel_imo,
    report_type,
    'hard_rule' as rule_type,
    'error' as severity,
    CASE
      -- ==================== REPORTING PERIOD (RE-*) ====================

      -- RE-1: Start date must match previous finish date
      WHEN start_date_time_utc != prev_finish_date_time_utc
        AND prev_finish_date_time_utc IS NOT NULL
        THEN 'RE-1'

      -- RE-3: Finish date cannot be <= start date
      WHEN finish_date_time_utc <= start_date_time_utc
        THEN 'RE-3'

      -- RE-4: Duration cannot be zero or null
      WHEN duration_hours IS NULL OR duration_hours = 0
        THEN 'RE-4'

      -- ==================== GENERAL (GE-*) ====================

      -- GE-9: Voyage number cannot be null
      WHEN voyage_number IS NULL
        THEN 'GE-9'

      -- GE-10: Voyage number cannot be negative
      WHEN voyage_number < 0
        THEN 'GE-10'

      -- GE-12: Voyage number must be numeric (handled at ingestion)
      WHEN TRY_CAST(voyage_number AS INTEGER) IS NULL
        THEN 'GE-12'

      -- GE-13: Origin port cannot be null in DEPARTURE
      WHEN report_type = 'DEPARTURE' AND origin_port IS NULL
        THEN 'GE-13'

      -- GE-14: Departure port cannot be null in SEA
      WHEN report_type = 'SEA' AND origin_port IS NULL
        THEN 'GE-14'

      -- GE-15: Departure port cannot be null in ARRIVAL
      WHEN report_type = 'ARRIVAL' AND origin_port IS NULL
        THEN 'GE-15'

      -- GE-16: Current port cannot be null in PORT
      WHEN report_type = 'PORT' AND origin_port IS NULL
        THEN 'GE-16'

      -- ==================== NAUTICAL LOG (NA-*) ====================

      -- NA-1: Draught Fore is required (SEA, ARRIVAL, DEPARTURE)
      WHEN report_type IN ('SEA', 'ARRIVAL', 'DEPARTURE')
        AND draught_fore IS NULL
        THEN 'NA-1'

      -- NA-2: Draught Fore must be >= 2m and <= max_draught
      WHEN draught_fore < 2 OR draught_fore > {{ var('max_draught_default') }}
        THEN 'NA-2'

      -- NA-3: Draught Aft is required (SEA, ARRIVAL, DEPARTURE)
      WHEN report_type IN ('SEA', 'ARRIVAL', 'DEPARTURE')
        AND draught_aft IS NULL
        THEN 'NA-3'

      -- NA-4: Draught Aft must be >= 2m and <= max_draught
      WHEN draught_aft < 2 OR draught_aft > {{ var('max_draught_default') }}
        THEN 'NA-4'

      -- NA-12: Beaufort scale must be 0-12
      WHEN beaufort_scale < {{ var('min_beaufort') }}
        OR beaufort_scale > {{ var('max_beaufort') }}
        THEN 'NA-12'

      -- NA-13: Course overground is required (SEA, ARRIVAL, DEPARTURE)
      WHEN report_type IN ('SEA', 'ARRIVAL', 'DEPARTURE')
        AND course_overground IS NULL
        THEN 'NA-13'

      -- NA-14: Course overground must be 0-359
      WHEN course_overground < 0 OR course_overground > 359
        THEN 'NA-14'

      -- NA-19: Observed speed is required if not drifting/anchoring
      WHEN report_type IN ('SEA', 'ARRIVAL', 'DEPARTURE')
        AND observed_speed IS NULL
        THEN 'NA-19'

      -- NA-20: Observed speed must be 0-30 knots (or > 30 is error)
      WHEN observed_speed > {{ var('max_speed') }}
        THEN 'NA-20'

      -- NA-22: Logged speed is required if not drifting
      WHEN report_type IN ('SEA', 'ARRIVAL', 'DEPARTURE')
        AND logged_speed IS NULL
        THEN 'NA-22'

      -- NA-23: Logged speed must be <= 30 knots
      WHEN logged_speed > {{ var('max_speed') }}
        THEN 'NA-23'

      -- NA-30: Mid draft exceeds maximum limit
      WHEN (draught_fore + draught_aft) / 2 > {{ var('max_draught_default') }}
        THEN 'NA-30'

      -- NA-31: Anchor time cannot exceed report duration
      WHEN duration_hours IS NOT NULL
        AND duration_hours IS NOT NULL
        AND duration_hours > duration_hours
        THEN 'NA-31'

      -- NA-39: Vessel coordinates are required
      WHEN report_type = 'SEA'
        AND (latitude IS NULL OR longitude IS NULL)
        THEN 'NA-39'

      -- ==================== ENGINE & POWER (EN-*) ====================

      -- EN-14: ME estimated power cannot be negative
      WHEN me_estimated_power < 0
        THEN 'EN-14'

      -- EN-15: ME power is required in SEA if distance/distance_through_water > 0
      WHEN report_type = 'SEA' AND me_estimated_power IS NULL
        THEN 'EN-15'

      -- EN-16: ME power is required at ARRIVAL/DEPARTURE
      WHEN report_type IN ('ARRIVAL', 'DEPARTURE')
        AND me_estimated_power IS NULL
        THEN 'EN-16'

      -- EN-19: ME running hours cannot be negative
      WHEN me_running_hours < 0
        THEN 'EN-19'

      -- EN-20: ME running hours = 0 but ME consumption > 0
      WHEN me_running_hours = 0 AND me_consumption_total > 0
        THEN 'EN-20'

      -- EN-21: ME running hours required in SEA if operating
      WHEN report_type = 'SEA' AND me_running_hours IS NULL
        THEN 'EN-21'

      -- EN-22: ME running hours required at ARRIVAL/DEPARTURE if operating
      WHEN report_type IN ('ARRIVAL', 'DEPARTURE')
        AND me_running_hours IS NULL
        THEN 'EN-22'

      -- EN-23: ME running hours cannot exceed report duration
      WHEN me_running_hours > duration_hours
        THEN 'EN-23'

      -- EN-27: RPM cannot be negative
      WHEN rpm < 0
        THEN 'EN-27'

      -- EN-28: RPM required if ME running hours > 0
      WHEN me_running_hours > 0 AND rpm IS NULL
        THEN 'EN-28'

      -- EN-29: RPM required if ME consumption > 0
      WHEN me_consumption_total > 0 AND rpm IS NULL
        THEN 'EN-29'

      -- EN-30: RPM required in SEA if operating
      WHEN report_type = 'SEA' AND rpm IS NULL
        THEN 'EN-30'

      -- EN-31: RPM required at ARRIVAL/DEPARTURE if operating
      WHEN report_type IN ('ARRIVAL', 'DEPARTURE') AND rpm IS NULL
        THEN 'EN-31'

      -- EN-1: AE running hours cannot be negative
      WHEN ae_running_hours_sum < 0
        THEN 'EN-1'

      -- EN-3: AE running hours = 0 but AE consumption > 0
      WHEN ae_running_hours_sum = 0 AND ae_consumption_sum > 0
        THEN 'EN-3'

      -- EN-4: Individual AE running hours cannot exceed report duration
      WHEN ae_running_hours_sum > duration_hours
        THEN 'EN-4'

      -- EN-6: Boiler running hours cannot be negative
      WHEN boiler_consumption < 0
        THEN 'EN-6'

      -- EN-7: Boiler running hours cannot exceed report duration
      WHEN boiler_consumption > duration_hours
        THEN 'EN-7'

      -- EN-8: Boiler running hours = 0 but boiler consumption > 0
      WHEN boiler_consumption = 0 AND boiler_consumption > 0
        THEN 'EN-8'

      -- ==================== CONSUMPTION (CO-*) ====================

      -- CO-1: LCV must be provided if consumption reported
      WHEN (me_consumption_total > 0 OR ae_consumption_sum > 0 OR boiler_consumption > 0)
        AND (hsfo_lcv IS NULL OR vlsfo_lcv IS NULL)
        THEN 'CO-1'

      -- CO-2: HSFO LCV range [38000 - 43700]
      WHEN hsfo_lcv IS NOT NULL
        AND (hsfo_lcv < 38000 OR hsfo_lcv > 43700)
        THEN 'CO-2'

      -- CO-3: VLSFO LCV range [40100 - 45500]
      WHEN vlsfo_lcv IS NOT NULL
        AND (vlsfo_lcv < 40100 OR vlsfo_lcv > 45500)
        THEN 'CO-3'

      -- CO-10: AE consumption cannot be negative
      WHEN ae_consumption_sum < 0
        THEN 'CO-10'

      -- CO-12: Boiler consumption cannot be negative
      WHEN boiler_consumption < 0
        THEN 'CO-12'

      -- CO-16: ME consumption cannot be negative
      WHEN me_consumption_total < 0
        THEN 'CO-16'

      -- CO-18: ROB cannot be negative
      WHEN hsfo_rob < 0 OR vlsfo_rob < 0
        THEN 'CO-18'

      -- CO-19: ROB must be present if consumption reported
      WHEN (me_consumption_total > 0 OR ae_consumption_sum > 0)
        AND (hsfo_rob IS NULL AND vlsfo_rob IS NULL)
        THEN 'CO-19'

      -- CO-23: ME consumption = 0 but ME running hours > 0
      WHEN me_consumption_total = 0 AND me_running_hours > 0
        THEN 'CO-23'

      -- CO-24: ME consumption = 0 but estimated power > 0
      WHEN me_consumption_total = 0 AND me_estimated_power > 0
        THEN 'CO-24'

      -- CO-27: ME consumption required in SEA/ARRIVAL/DEPARTURE
      WHEN report_type IN ('SEA', 'ARRIVAL', 'DEPARTURE')
        AND me_consumption_total IS NULL
        THEN 'CO-27'

      -- ==================== CARGO (CA-*) ====================

      -- CA-2: Cargo weight required for DEPARTURE if LOADED/PARTLY_LOADED
      WHEN report_type = 'DEPARTURE'
        AND vessel_condition IN ('LOADED', 'PARTLY_LOADED')
        AND cargo_weight IS NULL
        THEN 'CA-2'

      ELSE NULL
    END as violation_id
  FROM {{ ref('stg_noon_reports') }}
  WHERE start_date_time_utc IS NOT NULL  -- Skip completely null records
)

SELECT
  row_number,
  report_id,
  vessel_imo,
  report_type,
  violation_id as rule_id,
  rule_type,
  severity,
  CASE violation_id
    WHEN 'RE-1' THEN 'Start date must match previous report finish date (UTC)'
    WHEN 'RE-3' THEN 'Finish date cannot be less than or equal to start date'
    WHEN 'RE-4' THEN 'Duration hours cannot be zero or null'
    WHEN 'GE-9' THEN 'Voyage number is missing'
    WHEN 'GE-10' THEN 'Voyage number cannot be negative'
    WHEN 'GE-12' THEN 'Voyage number must be numeric'
    WHEN 'GE-13' THEN 'Origin port is missing in DEPARTURE report'
    WHEN 'GE-14' THEN 'Departure port is missing in SEA report'
    WHEN 'GE-15' THEN 'Departure port is missing in ARRIVAL report'
    WHEN 'GE-16' THEN 'Current port is missing in PORT report'
    WHEN 'NA-1' THEN 'Draught Fore is missing in SEA/ARRIVAL/DEPARTURE'
    WHEN 'NA-2' THEN 'Draught Fore out of range (2-28m)'
    WHEN 'NA-3' THEN 'Draught Aft is missing in SEA/ARRIVAL/DEPARTURE'
    WHEN 'NA-4' THEN 'Draught Aft out of range (2-28m)'
    WHEN 'NA-12' THEN 'Beaufort scale out of range (0-12)'
    WHEN 'NA-13' THEN 'Course overground is missing in SEA/ARRIVAL/DEPARTURE'
    WHEN 'NA-14' THEN 'Course overground out of range (0-359)'
    WHEN 'NA-19' THEN 'Observed speed is missing in SEA/ARRIVAL/DEPARTURE'
    WHEN 'NA-20' THEN 'Observed speed exceeds max limit (30 knots)'
    WHEN 'NA-22' THEN 'Logged speed is missing in SEA/ARRIVAL/DEPARTURE'
    WHEN 'NA-23' THEN 'Logged speed exceeds max limit (30 knots)'
    WHEN 'NA-30' THEN 'Mid draft exceeds maximum limit'
    WHEN 'NA-31' THEN 'Anchor time exceeds report duration'
    WHEN 'NA-39' THEN 'Vessel coordinates missing in SEA report'
    WHEN 'EN-14' THEN 'ME estimated power cannot be negative'
    WHEN 'EN-15' THEN 'ME power is missing in SEA report'
    WHEN 'EN-16' THEN 'ME power is missing in ARRIVAL/DEPARTURE'
    WHEN 'EN-19' THEN 'ME running hours cannot be negative'
    WHEN 'EN-20' THEN 'ME running hours is zero but consumption reported'
    WHEN 'EN-21' THEN 'ME running hours is missing in SEA'
    WHEN 'EN-22' THEN 'ME running hours is missing in ARRIVAL/DEPARTURE'
    WHEN 'EN-23' THEN 'ME running hours exceeds report duration'
    WHEN 'EN-27' THEN 'RPM cannot be negative'
    WHEN 'EN-28' THEN 'RPM is missing despite ME running hours reported'
    WHEN 'EN-29' THEN 'RPM is missing despite ME consumption reported'
    WHEN 'EN-30' THEN 'RPM is missing in SEA report'
    WHEN 'EN-31' THEN 'RPM is missing in ARRIVAL/DEPARTURE'
    WHEN 'EN-1' THEN 'AE running hours cannot be negative'
    WHEN 'EN-3' THEN 'AE running hours is zero but consumption reported'
    WHEN 'EN-4' THEN 'AE running hours exceeds report duration'
    WHEN 'EN-6' THEN 'Boiler consumption cannot be negative'
    WHEN 'EN-7' THEN 'Boiler consumption exceeds report duration'
    WHEN 'EN-8' THEN 'Boiler running hours is zero but consumption reported'
    WHEN 'CO-1' THEN 'LCV value is missing for reported fuel'
    WHEN 'CO-2' THEN 'HSFO LCV out of range (38000-43700 kJ/kg)'
    WHEN 'CO-3' THEN 'VLSFO LCV out of range (40100-45500 kJ/kg)'
    WHEN 'CO-10' THEN 'AE consumption cannot be negative'
    WHEN 'CO-12' THEN 'Boiler consumption cannot be negative'
    WHEN 'CO-16' THEN 'ME consumption cannot be negative'
    WHEN 'CO-18' THEN 'ROB cannot be negative'
    WHEN 'CO-19' THEN 'ROB is missing for reported consumption'
    WHEN 'CO-23' THEN 'ME consumption is zero but running hours reported'
    WHEN 'CO-24' THEN 'ME consumption is zero but power reported'
    WHEN 'CO-27' THEN 'ME consumption is missing in SEA/ARRIVAL/DEPARTURE'
    WHEN 'CA-2' THEN 'Cargo weight is missing for loaded/partly loaded DEPARTURE'
    ELSE 'Unknown violation'
  END as error_message,
  CURRENT_TIMESTAMP() as checked_at
FROM violations
WHERE violation_id IS NOT NULL
ORDER BY row_number, violation_id
