# dbt Test Suite Guide

This document explains how to run and interpret the maritime validation tests.

## Test Structure

### Tier 1: Hard Rules (Deterministic)
**File:** `tests/singular/test_hard_rules.sql`  
**Rules:** ~70 hard rules (deterministic, always fail when violated)  
**Examples:**
- Missing mandatory fields (RE-4, NA-1, EN-15)
- Negative values (EN-14, EN-19, CO-16)
- Out-of-range values (NA-12, NA-14, CO-2, CO-3)
- Cross-record consistency (RE-1, RE-3)

**Expected Pass Rate:** 80-85% for clean data

### Tier 2: Soft Rules (Pattern-Based)
**File:** `tests/singular/test_soft_rules.sql`  
**Anomalies:** ~9 pattern-based anomalies (context-dependent)  
**Examples:**
- Observed vs logged speed deviation > 2 knots
- Fuel consumption 3x above historical baseline
- Heavy weather but minimal speed variance
- Significant draft change without ballast operation
- ME power reported but zero consumption

**Expected Anomaly Rate:** 15-20% of rows for review

### Generic Tests
**Location:** `tests/generic/`  
**Built-in dbt tests:** not_null, accepted_values, relationships  
**Purpose:** Schema validation on key fields

---

## Running Tests

### Run All Tests
```bash
cd /Users/mayukh/Documents/My\ Repo/dbt
dbt test
```

**Output:**
```
Running with dbt 1.11.9
Found 1 model, 3 tests, 0 snapshots
Executing 3 tests:
  ✓ test_hard_rules (2 min)
  ✓ test_soft_rules (1.5 min)
  ✓ not_null_stg_noon_reports_report_id (15 sec)
Completed successfully
```

### Run Only Tier 1 (Hard Rules)
```bash
dbt test -s tag:tier1
```

Output: All hard rule violations found

### Run Only Tier 2 (Soft Rules)
```bash
dbt test -s tag:tier2
```

Output: All anomalies detected

### Store Test Failures
```bash
dbt test --store-failures
```

Creates a table with all failures:
```sql
SELECT * FROM dev_playground.test_results.test_hard_rules_failures LIMIT 10;
```

### Test a Single Model
```bash
dbt test -s stg_noon_reports
```

---

## Interpreting Results

### Hard Rules Output

| Column | Meaning |
|--------|---------|
| `row_number` | Batch row sequence |
| `report_id` | Report identifier |
| `vessel_imo` | Ship IMO |
| `rule_id` | RE-1, EN-14, CO-16, etc. |
| `severity` | "error" (always) |
| `error_message` | Human-readable error |
| `checked_at` | When test ran |

**Example:**
```
row_number | report_id | rule_id | error_message
1234       | RPT-5678  | EN-14   | ME estimated power cannot be negative
```

### Soft Rules Output

| Column | Meaning |
|--------|---------|
| `row_number` | Batch row sequence |
| `report_id` | Report identifier |
| `rule_id` | NA-ANOM-01, CO-ANOM-02, etc. |
| `anomaly_confidence` | 0.0-1.0 (1.0 = high confidence anomaly) |
| `error_message` | Human-readable flag |

**Example:**
```
row_number | report_id | rule_id      | anomaly_confidence | error_message
5678       | RPT-9999  | CO-ANOM-01   | 0.95               | ME fuel consumption is 3x std dev above baseline
```

---

## Test Counts

### Expected Violations (For Clean Data)

| Category | Hard Rules | Soft Rules | Rate |
|----------|-----------|-----------|------|
| Reporting Period | 5-10 | 2-5 | < 1% |
| General | 10-20 | 1-2 | 1-2% |
| Nautical Log | 50-100 | 30-50 | 3-5% |
| Engine & Power | 100-200 | 10-20 | 5-10% |
| Consumption | 150-300 | 20-40 | 10-15% |
| Cargo | 5-10 | 0-2 | < 1% |
| EU-ETS | 0-5 | 0-1 | < 0.5% |
| **TOTAL** | **320-645** | **63-120** | **~20%** |

For **10,000 rows**:
- Hard rule violations: 320-645 rows (3-6%)
- Soft rule anomalies: 630-1,200 rows (6-12%)
- **Total flagged for review: ~1,000-1,800 rows (10-18%)**

---

## Interpreting Specific Tests

### test_hard_rules.sql

**What it does:**
- Evaluates ~70 hard rules on every row
- Returns all violations (one row per violation per rule)
- Severity is always "error"

**Key Rules:**
- **RE (Reporting):** Date continuity, duration validation
- **GE (General):** Voyage, port, report type validation
- **NA (Nautical):** Draft, speed, course, Beaufort validation
- **EN (Engine):** Hours, power, RPM, consumption validation
- **CO (Consumption):** Fuel LCV, ROB, negative values validation
- **CA (Cargo):** Cargo weight, loading condition validation

**When to Review:**
- Every hard rule violation is a real error
- Needs to be fixed in source data
- Count violations by rule_id to find patterns

### test_soft_rules.sql

**What it does:**
- Detects 9 pattern-based anomalies
- Compares to 90-day historical baseline
- Returns anomalies with confidence score (0.0-1.0)
- Severity is always "warning"

**Key Anomalies:**
- **NA-ANOM-01:** Speed deviation > 2 knots (obs vs logged)
- **NA-ANOM-02:** Observed speed 3x baseline std dev
- **NA-ANOM-03:** Heavy weather but minimal speed variance
- **CO-ANOM-01:** ME consumption 3x baseline std dev
- **CO-ANOM-02:** ME consumption 20% above historical max
- **EN-ANOM-01:** ME power reported but zero consumption

**When to Review:**
- Anomalies with confidence > 0.7 warrant investigation
- May be valid maritime context (storms, ballast ops, etc.)
- Use for discovering data quality trends

---

## Common Queries

### Find Most Common Violations
```sql
SELECT 
  rule_id,
  COUNT(*) as violation_count,
  ROUND(100.0 * COUNT(*) / 10000, 2) as percent_of_total
FROM dev_playground.test_results.test_hard_rules_failures
GROUP BY rule_id
ORDER BY violation_count DESC;
```

### Find Vessels with Most Violations
```sql
SELECT
  vessel_imo,
  COUNT(*) as violation_count,
  COUNT(DISTINCT rule_id) as unique_rules_violated
FROM dev_playground.test_results.test_hard_rules_failures
GROUP BY vessel_imo
ORDER BY violation_count DESC
LIMIT 10;
```

### Find High-Confidence Anomalies
```sql
SELECT
  row_number,
  report_id,
  rule_id,
  ROUND(anomaly_confidence, 2) as confidence,
  error_message
FROM dev_playground.test_results.test_soft_rules_failures
WHERE anomaly_confidence > 0.8
ORDER BY anomaly_confidence DESC;
```

### Data Quality Report
```sql
SELECT
  'Hard Rules' as test_type,
  COUNT(*) as violations,
  ROUND(100.0 * COUNT(*) / 10000, 2) as percent
FROM dev_playground.test_results.test_hard_rules_failures

UNION ALL

SELECT
  'Soft Rules (Anomalies)',
  COUNT(*),
  ROUND(100.0 * COUNT(*) / 10000, 2)
FROM dev_playground.test_results.test_soft_rules_failures;
```

---

## Test Execution Flow

```
Input: 10,000 noon reports
  ↓
[test_hard_rules.sql] - ~2 minutes
  → Output: ~320-645 violations
  ↓
[test_soft_rules.sql] - ~1.5 minutes
  → Output: ~630-1,200 anomalies
  ↓
[Generic tests] - ~30 seconds
  → Output: Schema validation results
  ↓
Results Summary:
  - Hard violations: 3-6% (require fixing)
  - Soft anomalies: 6-12% (require review)
  - Total flagged: 10-18%
```

---

## Phase 3: AI Validation (Coming Next)

Once tests complete, **Tier 3 AI validation** will:

1. Read flagged rows from hard and soft rule tests
2. Batch 50-100 anomalies per Claude Haiku call
3. AI judges: "valid_exception" vs "data_error"
4. Store verdicts in validation_results table

**Expected:** ~1,500-2,000 tokens for 10K rows

---

## Troubleshooting

### Test Runs Slow (> 5 minutes)
- Check Snowflake warehouse size (should be XS or larger)
- Reduce historical window in soft rules (currently 90 days)
- Add row limit for testing: `WHERE ROW_NUMBER() < 1000`

### Tests Fail with "Column not found"
- Verify column mappings in `dbt_project.yml`
- Run: `dbt compile` to check for mapping errors
- Check that staging model runs: `dbt run -s staging`

### Too Many Violations
- Likely data quality issue in source
- Run: `SELECT rule_id, COUNT(*) FROM test_failures GROUP BY rule_id`
- Fix top 3 violations at source

### Soft Rules Show No Anomalies
- Historical baseline needs 10+ samples per vessel/report_type
- Wait for more data to accumulate
- Check: `WHERE sample_count > 10` in soft rules query

---

## Next Steps

1. ✅ Run `dbt test` to validate all rules
2. ✅ Review hard rule violations (3-6% expected)
3. ✅ Review soft rule anomalies (6-12% expected)
4. → Prepare flagged rows for Tier 3 AI validation
5. → Deploy Claude Haiku integration (Phase 3)

**Status:** Tests ready to run! 🧪
