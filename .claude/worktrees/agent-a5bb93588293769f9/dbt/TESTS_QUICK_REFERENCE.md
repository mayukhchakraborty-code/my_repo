# dbt Tests - Quick Reference Card

## Run Tests

```bash
cd /Users/mayukh/Documents/My\ Repo/dbt
dbt test                              # All tests
dbt test -s tag:tier1                 # Hard rules only
dbt test -s tag:tier2                 # Soft rules only
dbt test -s test_hard_rules           # Single test
dbt test --store-failures             # Save to table
```

## Expected Results (10,000 rows)

| Tier | Type | Count | % of Data | Pass Rate |
|------|------|-------|-----------|-----------|
| **Tier 1** | Hard Rules | 300-600 | 3-6% | 94-97% |
| **Tier 2** | Soft Anomalies | 630-1,200 | 6-12% | 88-94% |
| **Combined** | Total Flagged | 930-1,800 | 9-18% | 82-91% |

## Test Files

### Tier 1: Hard Rules (test_hard_rules.sql)
**~70 deterministic checks**

```
Missing fields    → RE-4, NA-1, EN-15, CO-27
Negative values   → EN-14, EN-19, CO-16
Out of range      → NA-12, NA-14, NA-20, NA-23
Date continuity   → RE-1, RE-3
Cross-field       → GE-13, GE-14, EN-20, CO-23
```

**Severity:** Always "error" (must be fixed)

### Tier 2: Soft Rules (test_soft_rules.sql)
**~9 pattern-based anomalies**

```
Speed anomalies    → NA-ANOM-01 to NA-ANOM-04
Fuel anomalies     → CO-ANOM-01 to CO-ANOM-02
Power anomalies    → EN-ANOM-01
Duration anomalies → RE-ANOM-01 to RE-ANOM-02
```

**Severity:** Always "warning" (needs review)  
**Confidence:** 0.0-1.0 score (higher = more likely issue)

## Query Results

```sql
-- All hard rule violations
SELECT * FROM dev_playground.test_results.test_hard_rules_failures;

-- All soft rule anomalies
SELECT * FROM dev_playground.test_results.test_soft_rules_failures;

-- Top violations
SELECT rule_id, COUNT(*) as count
FROM dev_playground.test_results.test_hard_rules_failures
GROUP BY rule_id
ORDER BY count DESC;

-- High-confidence anomalies
SELECT row_number, rule_id, anomaly_confidence, error_message
FROM dev_playground.test_results.test_soft_rules_failures
WHERE anomaly_confidence > 0.7
ORDER BY anomaly_confidence DESC;
```

## What Each Rule/Anomaly Means

### RE (Reporting Period) Rules
- **RE-1:** Start date doesn't match previous report's finish date
- **RE-3:** Finish date ≤ start date (invalid duration)
- **RE-4:** Duration is zero or missing
- **RE-ANOM-01:** Report duration < 6 minutes
- **RE-ANOM-02:** Report duration > 24 hours

### GE (General) Rules
- **GE-9:** Voyage number missing
- **GE-10:** Voyage number negative
- **GE-13/14/15/16:** Port missing in specific report type

### NA (Nautical Log) Rules
- **NA-1/3:** Draft (fore/aft) missing
- **NA-2/4:** Draft out of range (2-28m)
- **NA-12:** Beaufort out of range (0-12)
- **NA-13/14:** Course overground missing or out of range
- **NA-19/20:** Observed speed missing or > 30 knots
- **NA-22/23:** Logged speed missing or > 30 knots
- **NA-ANOM-01:** Speed deviation > 2 knots (obs vs logged)
- **NA-ANOM-02:** Observed speed 3x above baseline
- **NA-ANOM-03:** Heavy weather but minimal speed variance
- **NA-ANOM-04:** Draft change > 1m without ballast operation

### EN (Engine & Power) Rules
- **EN-14:** ME power negative
- **EN-19:** ME running hours negative
- **EN-20:** ME running hours = 0 but consumption > 0
- **EN-27:** RPM negative
- **EN-28:** RPM missing when ME hours > 0
- **EN-ANOM-01:** ME power reported but zero consumption

### CO (Consumption) Rules
- **CO-1:** LCV missing for reported fuel
- **CO-2/3:** Fuel LCV out of range
- **CO-10:** AE consumption negative
- **CO-16:** ME consumption negative
- **CO-18:** ROB negative
- **CO-19:** ROB missing when consumption reported
- **CO-23:** ME consumption = 0 but hours reported
- **CO-24:** ME consumption = 0 but power reported
- **CO-ANOM-01:** ME consumption 3x baseline
- **CO-ANOM-02:** ME consumption 20% above max

### CA (Cargo) Rules
- **CA-2:** Cargo weight missing for loaded departure

## Thresholds (dbt_project.yml)

```yaml
max_draught_default: 28       # meters
max_speed: 30                 # knots
max_beaufort: 12
min_fuel_lcv: 38000           # kJ/kg
max_fuel_lcv: 55000           # kJ/kg
```

## Soft Rule Thresholds

```yaml
# Historical window: 90 days
# Outlier threshold: 3x standard deviation
# Speed deviation: > 2 knots
# Sample minimum: 10 historical rows
# Confidence scores: 0.0-1.0
```

## Next Steps

1. Run: `dbt test`
2. Review hard rule violations (fix all errors)
3. Review soft rule anomalies (investigate high-confidence flags)
4. → Phase 3: Claude Haiku AI validation
   - Judge Tier 2 anomalies: "valid_exception" vs "data_error"
   - Batch 50-100 anomalies per call
   - Store verdicts in validation_results table

---

**Status:** Test suite ready! 🧪  
**Next:** Run `dbt test` and review results
