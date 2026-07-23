{{
  config(
    materialized='table',
    tags=['marts', 'validation_results'],
    description='Unified validation results from all tiers (hard rules, soft rules, AI verdicts)'
  )
}}

-- Combines Tier 1 (hard rules) + Tier 2 (soft rules) + Tier 3 (AI verdicts)
-- Single source of truth for validation status

WITH hard_rules AS (
  -- Tier 1: Hard rules violations
  SELECT
    row_number,
    report_id,
    vessel_imo,
    report_type,
    rule_id,
    rule_type,
    severity,
    error_message,
    NULL as anomaly_confidence,
    1 as violation_count,
    NULL as ai_verdict,
    NULL as ai_confidence,
    NULL as ai_reasoning
  FROM {{ ref('test_hard_rules') }}
),

soft_rules AS (
  -- Tier 2: Soft rules anomalies
  SELECT
    row_number,
    report_id,
    vessel_imo,
    report_type,
    rule_id,
    rule_type,
    severity,
    error_message,
    anomaly_confidence,
    1 as violation_count,
    NULL as ai_verdict,
    NULL as ai_confidence,
    NULL as ai_reasoning
  FROM {{ ref('test_soft_rules') }}
),

combined_violations AS (
  SELECT * FROM hard_rules
  UNION ALL
  SELECT * FROM soft_rules
)

SELECT
  row_number,
  report_id,
  vessel_imo,
  report_type,
  rule_id,
  rule_type,
  severity,
  error_message,
  anomaly_confidence,
  violation_count,
  ai_verdict,
  ai_confidence,
  ai_reasoning,
  CURRENT_TIMESTAMP() as validated_at,
  'dbt' as validation_source
FROM combined_violations
ORDER BY row_number, severity DESC, rule_id
