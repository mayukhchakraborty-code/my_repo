# Maritime Validator - dbt Project

**A three-tier validation framework for maritime noon reports**

```
Tier 1: Hard Rules (SQL tests)        → Instant validation
  ↓
Tier 2: Soft Rules (Pattern detection) → Anomaly flagging  
  ↓
Tier 3: AI Validation (Claude Haiku)   → Context judgment
```

---

## 📊 Project Overview

This dbt project validates **10,000+ maritime noon reports** loaded from AWS to Snowflake:
- **Database:** `dev_playground`
- **Schema:** `hapag_lloyd_test`
- **Table:** `stg_vessel_reports_hapag`

**Validation Rules:** 550+ maritime-specific checks across 7 categories

### Categories
- **Reporting Period:** Date/time validations (RE-1 to RE-9)
- **General:** Voyage, port, operating condition checks (GE-1 to GE-27)
- **Nautical Log:** Draft, speed, course, weather (NA-1 to NA-43)
- **Engine & Power:** ME/AE hours, RPM, power (EN-1 to EN-35)
- **Consumption:** Fuel, oil, electricity (CO-1 to CO-46)
- **Cargo:** Weight, loading condition (CA-1 to CA-5)
- **EU-ETS:** Regulatory voyage tracking (EU-1 to EU-8)

---

## 🚀 Quick Start

### Phase 1: Setup (Current)
**Status:** ✅ Files Created, 🔧 Configuration Needed

**Your tasks:**
1. Edit `profiles.yml` → Add Snowflake credentials
2. Edit `dbt_project.yml` → Add column mappings
3. Run `dbt source freshness` → Test connection
4. Run `dbt run -s staging` → Build staging model

**See:** `SETUP_CHECKLIST.md` for step-by-step instructions

### Phase 2: Validation Rules
**Status:** 📋 Planning

**Coming next:**
- Extract 550 rules from CSV → dbt seeds
- Build `test_hard_rules.sql` (~350 checks)
- Build `test_soft_rules.sql` (pattern detection)
- Build intermediate models for Tier 1 & 2 validation

### Phase 3: AI Validation
**Status:** 📋 Planning

**Coming next:**
- Create dbt Python macros for Claude integration
- Batch flagged rows → Claude Haiku
- Store AI verdicts in validation_results table

### Phase 4: Results & Monitoring
**Status:** 📋 Planning

**Coming next:**
- Build `marts/validation_results.sql` (unified output)
- Create dashboard to view results
- Set up dbt Cloud scheduling

---

## 📁 Project Structure

```
dbt/
├── dbt_project.yml              # Main config (column mappings, variables)
├── profiles.yml                 # Snowflake credentials template
├── README.md                    # This file
├── SETUP_CHECKLIST.md           # Step-by-step setup instructions
├── COLUMN_MAPPING_GUIDE.md      # How to map customer columns
│
├── models/
│   ├── sources.yml              # Define stg_vessel_reports_hapag table
│   ├── staging/
│   │   ├── stg_noon_reports.sql # Normalize customer columns
│   │   └── stg_validation_rules.sql # Rules lookup table (Phase 2)
│   ├── intermediate/
│   │   ├── int_tier1_hard_rules.sql # Tier 1 violations (Phase 2)
│   │   ├── int_tier2_anomalies.sql  # Tier 2 anomalies (Phase 3)
│   │   └── int_cross_report_checks.sql # Multi-report validations
│   └── marts/
│       ├── validation_results.sql # Final output with AI verdicts (Phase 4)
│       └── validation_summary.sql # Stats/metrics
│
├── tests/
│   ├── generic/
│   │   ├── not_null.sql
│   │   ├── accepted_values.sql
│   │   └── relationships.sql
│   └── singular/
│       ├── test_hard_rules.sql (Phase 2)
│       ├── test_soft_rules.sql (Phase 2)
│       ├── test_cross_report_logic.sql
│       └── test_data_integrity.sql
│
├── macros/
│   ├── tier1_rules/
│   │   ├── check_mandatory_fields.sql
│   │   ├── check_range_values.sql
│   │   └── check_negative_values.sql
│   ├── tier2_rules/
│   │   ├── detect_speed_anomalies.sql
│   │   ├── detect_fuel_anomalies.sql
│   │   └── detect_draft_anomalies.sql
│   ├── tier3_ai_validation.sql (Phase 3)
│   └── utils/
│       ├── get_rule_by_id.sql
│       └── apply_vessel_context.sql
│
├── seeds/
│   ├── validation_rules.csv (Phase 2)
│   └── vessel_metadata.csv
│
├── snapshots/
└── analysis/
```

---

## 📝 Key Files

### Configuration
- **`dbt_project.yml`** - Main configuration
  - Snowflake profile
  - Model materialization (view/table)
  - Column mappings (customer columns → validation fields)
  - Variables (draft limits, fuel specs, etc.)

- **`profiles.yml`** - Snowflake connection
  - Account ID, username, password
  - Database, schema, warehouse
  - Role and thread settings

### Staging Models
- **`stg_noon_reports.sql`** - Normalizes raw data
  - Maps customer column names to standard fields
  - Adds window functions for multi-report checks
  - Used by all downstream validation models

### Documentation
- **`SETUP_CHECKLIST.md`** - Step-by-step setup guide
- **`COLUMN_MAPPING_GUIDE.md`** - How to map your columns

---

## 🔧 Setup Instructions

### 1. Install Dependencies
```bash
cd /Users/mayukh/Documents/My\ Repo/dbt
python -m venv .venv
source .venv/bin/activate
pip install dbt-core dbt-snowflake
```

### 2. Configure Snowflake Connection
Edit `profiles.yml`:
```yaml
maritime_validator:
  outputs:
    dev:
      type: snowflake
      account: xy12345.us-east-1      # Your account
      user: your.email@company.com    # Your username
      password: xxxxxxxx              # Your password
      role: TRANSFORMER               # Your role
      database: dev_playground
      schema: hapag_lloyd_test
      warehouse: COMPUTE_WH
```

### 3. Map Your Columns
Edit `dbt_project.yml`, update `vars.column_mappings`:
```yaml
vars:
  column_mappings:
    report_id: "ACTUAL_COLUMN_NAME"
    vessel_imo: "YOUR_COLUMN_NAME"
    # ... etc
```

See `COLUMN_MAPPING_GUIDE.md` for details.

### 4. Test Connection
```bash
dbt source freshness
```

### 5. Build Staging Model
```bash
dbt run -s staging
```

---

## 🧪 Running Tests

### All tests
```bash
dbt test
```

### Specific tags
```bash
dbt test -s tag:tier1        # Hard rules only
dbt test -s tag:tier2        # Soft rules only
dbt test -s tag:staging      # Staging models
```

### Singular tests
```bash
dbt test -s test_hard_rules
dbt test -s test_soft_rules
```

### Store failures
```bash
dbt test --store-failures    # Creates test_results schema with failures
```

---

## 📊 Expected Outputs

### Tier 1 (Hard Rules)
**80-85% pass rate** expected for clean data

Example violations:
- Missing mandatory fields
- Negative values
- Out-of-range values (draft, speed, Beaufort)

### Tier 2 (Soft Rules)
**15-20% anomalies** flagged for review

Example flags:
- Fuel consumption 3x above baseline
- Speed deviation > 2 knots from logged
- Draft change without ballast water change

### Tier 3 (AI Validation)
**Claude Haiku judges context**

Example verdicts:
- "valid_exception: High fuel burn due to bad weather"
- "data_error: Fuel consumption can't be 0 with running hours"

---

## 🔄 Validation Pipeline

```
Raw Data in Snowflake
        ↓
stg_noon_reports (normalize columns)
        ↓
int_tier1_hard_rules (~350 deterministic checks)
        ↓
int_tier2_anomalies (pattern detection + historical comparison)
        ↓
validation_results (unified output, ready for Tier 3)
        ↓
Claude Haiku (AI judgment on flagged rows)
        ↓
Final validated data + AI verdicts
```

---

## 📈 Efficiency Metrics

**For 10,000 rows:**
- Tier 1: < 1 second (pure SQL)
- Tier 2: < 2 seconds (anomaly detection)
- Tier 3: 1-2 minutes (Claude batch processing)
- **Total: 2-3 minutes end-to-end**

**Token usage:**
- Tier 1: 0 tokens
- Tier 2: 0 tokens  
- Tier 3: ~1,500-2,000 tokens (3% of rows × batching)

---

## 🎯 Next Phase Triggers

When `dbt run -s staging` completes successfully, you're ready for:

**Phase 2: Extract 550 Validation Rules**
- Extract rules from CSV files
- Build `test_hard_rules.sql` and `test_soft_rules.sql`
- Create intermediate validation models
- Run `dbt test` to validate all rules

---

## 📞 Support

### Troubleshooting

**"Cannot connect to Snowflake"**
- Check `profiles.yml` credentials
- Verify you can log in to Snowflake directly
- Check role has access to schema

**"Column X not found"**
- Review actual column names in Snowflake
- Update `column_mappings` in `dbt_project.yml`
- Rerun `dbt run -s staging`

**"dbt: command not found"**
- Activate virtual environment: `source .venv/bin/activate`
- Install dbt: `pip install dbt-snowflake`

---

## 📚 References

- **dbt Docs:** https://docs.getdbt.com
- **Snowflake dbt:** https://docs.getdbt.com/reference/warehouse-setups/snowflake-setup
- **Maritime Validation Rules:** See `COLUMN_MAPPING_GUIDE.md`

---

**Status:** Phase 1 Foundation Complete ✅  
**Next:** Configure and test connection 🔧  
**Phase 2:** Extract validation rules 📋  

Let's build! 🚀
