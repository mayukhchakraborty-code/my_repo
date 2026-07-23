-- Maritime Soft Rules Validation Test (Tier 2)
-- Implements pattern-based anomaly detection
-- Tags: tier2, soft_rules, warning, anomaly
--
-- A soft rule flags anomalies that might be valid in maritime context
-- Examples: outliers, cross-field inconsistencies, contextual deviations
--
-- Output: Potential anomalies with confidence score (0.0-1.0)

WITH historical_context AS (
  -- Build historical baseline for anomaly detection
  SELECT
    vessel_imo,
    report_type,
    AVG(CAST(observed_speed AS FLOAT)) as avg_observed_speed,
    STDDEV(CAST(observed_speed AS FLOAT)) as stddev_observed_speed,
    AVG(CAST(logged_speed AS FLOAT)) as avg_logged_speed,
    AVG(CAST(me_consumption_total AS FLOAT)) as avg_me_consumption,
    STDDEV(CAST(me_consumption_total AS FLOAT)) as stddev_me_consumption,
    MAX(CAST(me_consumption_total AS FLOAT)) as max_me_consumption,
    COUNT(*) as sample_count
  FROM {{ ref('stg_noon_reports') }}
  WHERE start_date_time_utc >= DATEADD(day, -90, CURRENT_DATE())  -- Last 90 days
    AND vessel_imo IS NOT NULL
  GROUP BY vessel_imo, report_type
),

anomalies AS (
  SELECT
    r.row_number,
    r.report_id,
    r.vessel_imo,
    r.report_type,
    'soft_rule' as rule_type,
    'warning' as severity,

    -- Speed anomalies
    CASE
      WHEN ABS(CAST(r.observed_speed AS FLOAT) - CAST(r.logged_speed AS FLOAT)) > 2.0
        AND h.sample_count > 10
        THEN 1
      ELSE 0
    END as speed_deviation_flag,

    CASE
      WHEN (CAST(r.observed_speed AS FLOAT) - h.avg_observed_speed) / NULLIF(h.stddev_observed_speed, 0) > 3.0
        AND h.sample_count > 10
        THEN 1
      ELSE 0
    END as speed_outlier_flag,

    -- Fuel consumption anomalies
    CASE
      WHEN (CAST(r.me_consumption_total AS FLOAT) - h.avg_me_consumption) / NULLIF(h.stddev_me_consumption, 0) > 3.0
        AND h.sample_count > 10
        AND r.me_consumption_total > 0
        THEN 1
      ELSE 0
    END as fuel_consumption_outlier_flag,

    CASE
      WHEN CAST(r.me_consumption_total AS FLOAT) > h.max_me_consumption * 1.2
        AND h.sample_count > 10
        THEN 1
      ELSE 0
    END as fuel_consumption_high_flag,

    -- Cross-field consistency anomalies
    CASE
      WHEN r.beaufort_scale > 5
        AND ABS(CAST(r.observed_speed AS FLOAT) - CAST(r.logged_speed AS FLOAT)) < 0.5
        THEN 1  -- In rough weather, obs vs log speed should differ more
      ELSE 0
    END as weather_speed_mismatch_flag,

    -- Draft change anomalies
    CASE
      WHEN ABS((CAST(r.draught_fore AS FLOAT) - CAST(r.prev_draught_fore AS FLOAT))) > 1.0
        AND r.prev_draught_fore IS NOT NULL
        THEN 1  -- Significant draft change (possible ballast operation)
      ELSE 0
    END as draft_change_flag,

    -- ME power vs consumption consistency
    CASE
      WHEN r.me_estimated_power > 0 AND r.me_consumption_total = 0
        THEN 1  -- Engine running but no consumption reported?
      ELSE 0
    END as power_consumption_mismatch_flag,

    -- Duration anomalies
    CASE
      WHEN r.duration_hours < 0.1
        THEN 1  -- Report period < 6 minutes
      ELSE 0
    END as very_short_duration_flag,

    CASE
      WHEN r.duration_hours > 25.5
        THEN 1  -- Report period > 24 hours
      ELSE 0
    END as very_long_duration_flag,

    -- Calculate overall anomaly score (0.0-1.0)
    (
      CAST(
        CASE WHEN ABS(CAST(r.observed_speed AS FLOAT) - CAST(r.logged_speed AS FLOAT)) > 2.0 THEN 1 ELSE 0 END
        + CASE WHEN (CAST(r.me_consumption_total AS FLOAT) - h.avg_me_consumption) / NULLIF(h.stddev_me_consumption, 0) > 3.0 THEN 1 ELSE 0 END
        + CASE WHEN r.beaufort_scale > 5 AND ABS(CAST(r.observed_speed AS FLOAT) - CAST(r.logged_speed AS FLOAT)) < 0.5 THEN 1 ELSE 0 END
        + CASE WHEN r.me_estimated_power > 0 AND r.me_consumption_total = 0 THEN 1 ELSE 0 END
        AS FLOAT
      ) / 4.0
    ) as anomaly_score

  FROM {{ ref('stg_noon_reports') }} r
  LEFT JOIN historical_context h
    ON r.vessel_imo = h.vessel_imo
    AND r.report_type = h.report_type
)

SELECT
  row_number,
  report_id,
  vessel_imo,
  report_type,
  rule_type,
  severity,

  -- Generate rule_id based on detected anomaly
  CASE
    WHEN speed_deviation_flag = 1 THEN 'NA-ANOM-01'
    WHEN speed_outlier_flag = 1 THEN 'NA-ANOM-02'
    WHEN fuel_consumption_outlier_flag = 1 THEN 'CO-ANOM-01'
    WHEN fuel_consumption_high_flag = 1 THEN 'CO-ANOM-02'
    WHEN weather_speed_mismatch_flag = 1 THEN 'NA-ANOM-03'
    WHEN draft_change_flag = 1 THEN 'NA-ANOM-04'
    WHEN power_consumption_mismatch_flag = 1 THEN 'EN-ANOM-01'
    WHEN very_short_duration_flag = 1 THEN 'RE-ANOM-01'
    WHEN very_long_duration_flag = 1 THEN 'RE-ANOM-02'
    ELSE 'UNKNOWN'
  END as rule_id,

  -- Error message for the anomaly
  CASE
    WHEN speed_deviation_flag = 1 THEN 'Speed deviation > 2 knots between observed and logged'
    WHEN speed_outlier_flag = 1 THEN 'Observed speed is 3x std dev above baseline'
    WHEN fuel_consumption_outlier_flag = 1 THEN 'ME fuel consumption is 3x std dev above baseline'
    WHEN fuel_consumption_high_flag = 1 THEN 'ME fuel consumption is 20% above historical maximum'
    WHEN weather_speed_mismatch_flag = 1 THEN 'Heavy weather (Beaufort > 5) but minimal speed variance'
    WHEN draft_change_flag = 1 THEN 'Significant draft change (>1m) - possible ballast operation'
    WHEN power_consumption_mismatch_flag = 1 THEN 'ME power reported but zero consumption'
    WHEN very_short_duration_flag = 1 THEN 'Report duration < 6 minutes'
    WHEN very_long_duration_flag = 1 THEN 'Report duration > 24 hours'
    ELSE 'Unknown anomaly type'
  END as error_message,

  ROUND(anomaly_score, 2) as anomaly_confidence,
  CURRENT_TIMESTAMP() as checked_at

FROM anomalies

WHERE (
  speed_deviation_flag = 1
  OR speed_outlier_flag = 1
  OR fuel_consumption_outlier_flag = 1
  OR fuel_consumption_high_flag = 1
  OR weather_speed_mismatch_flag = 1
  OR draft_change_flag = 1
  OR power_consumption_mismatch_flag = 1
  OR very_short_duration_flag = 1
  OR very_long_duration_flag = 1
)

ORDER BY row_number, anomaly_score DESC
