# dbt Setup Checklist - Phase 1

## ✅ Completed
- [x] Create `dbt_project.yml` with Snowflake configuration
- [x] Create `profiles.yml` template
- [x] Create directory structure (models, tests, macros, seeds)
- [x] Create `sources.yml` pointing to Snowflake table
- [x] Create staging model `stg_noon_reports.sql`
- [x] Create vessel metadata seed template
- [x] Create column mapping guide

## 🔧 Next Steps (Do These Now)

### Step 1: Configure Snowflake Connection
**File:** `/Users/mayukh/Documents/My Repo/dbt/profiles.yml`

Replace these placeholders with your Snowflake credentials:
```yaml
account: YOUR_SNOWFLAKE_ACCOUNT_ID      # e.g., "xy12345.us-east-1"
user: YOUR_USERNAME                      # e.g., "mayukh@zeronorth.com"
password: YOUR_PASSWORD                  # Your Snowflake password
role: TRANSFORMER                        # Your role in Snowflake
warehouse: COMPUTE_WH                    # Your warehouse name
```

**Where to find these:**
- `account`: In Snowflake URL (app.snowflake.com/**xy12345**/...)
- `user`: Your Snowflake username
- `password`: Your Snowflake password
- `role`: Ask your Snowflake admin (usually TRANSFORMER or similar)
- `warehouse`: In Snowflake → Compute (usually COMPUTE_WH or XS_WH)

### Step 2: Map Your Column Names
**File:** `/Users/mayukh/Documents/My Repo/dbt/dbt_project.yml`

Follow the guide in `COLUMN_MAPPING_GUIDE.md`:

1. Query your Snowflake table:
   ```sql
   SELECT * FROM dev_playground.hapag_lloyd_test.stg_vessel_reports_hapag LIMIT 1;
   ```

2. Copy actual column names into `dbt_project.yml` under `vars.column_mappings`

3. Example for your data:
   ```yaml
   vars:
     column_mappings:
       report_id: "REPORT_ID"              # Whatever your column is actually called
       vessel_imo: "VESSEL_IMO"
       # ... etc
   ```

### Step 3: Test Snowflake Connection

```bash
cd /Users/mayukh/Documents/My\ Repo/dbt

# Activate Python environment
source .venv/bin/activate

# Test source freshness
dbt source freshness

# Expected output:
# ✓ 1 source selected
# ✓ source freshness verified
```

If you get connection errors:
- Check `profiles.yml` credentials
- Verify Snowflake account ID format
- Make sure you can log into Snowflake directly first

### Step 4: Build Staging Model

```bash
cd /Users/mayukh/Documents/My\ Repo/dbt

# Build the staging model
dbt run -s staging

# Expected output:
# ✓ Running with dbt 1.11.9
# ✓ Found 1 model, 0 tests, 0 snapshots
# ✓ Executing create view model stg_noon_reports
# ✓ Completed successfully
```

### Step 5: Verify Data

```bash
# Quick check in Snowflake
SELECT 
  report_id, 
  vessel_imo, 
  report_type, 
  COUNT(*) as row_count
FROM dev_playground.analytics_staging.stg_noon_reports
GROUP BY 1, 2, 3
LIMIT 10;
```

---

## 📋 Deliverables Created

| File | Purpose | Status |
|------|---------|--------|
| `dbt_project.yml` | Main dbt configuration | ✅ Ready |
| `profiles.yml` | Snowflake credentials template | 🔧 Needs your credentials |
| `models/sources.yml` | Define Snowflake table | ✅ Ready |
| `models/staging/stg_noon_reports.sql` | Normalize columns | ✅ Ready |
| `seeds/vessel_metadata.csv` | Ship specs reference | ✅ Template ready |
| `COLUMN_MAPPING_GUIDE.md` | How to map columns | ✅ Guide ready |
| `SETUP_CHECKLIST.md` | This file | ✅ You are here |

---

## ⏱️ Time Estimate

- **Step 1 (Snowflake config):** 5 minutes
- **Step 2 (Column mapping):** 10-15 minutes (depends on your schema complexity)
- **Step 3 (Test connection):** 2 minutes
- **Step 4 (Run dbt):** 2 minutes
- **Step 5 (Verify):** 2 minutes

**Total: ~30 minutes**

---

## 🎯 After Phase 1 Complete

Once you've completed all steps above and verified the staging model works:

1. Share your **actual column names** (from Step 2)
2. Update `vessel_metadata.csv` with your ships
3. Then we'll move to **Phase 2: Extract 550 Validation Rules** ⚡

---

## ❓ Troubleshooting

### "dbt: command not found"
```bash
cd /Users/mayukh/Documents/My\ Repo/dbt
source .venv/bin/activate
dbt --version
```

### "Authentication failed"
- Check credentials in `profiles.yml`
- Test by logging into Snowflake UI first
- Verify role has access to `dev_playground.hapag_lloyd_test`

### "Table not found"
- Check schema name: `hapag_lloyd_test` (case-sensitive)
- Verify table: `stg_vessel_reports_hapag` exists
- Run in Snowflake: `SELECT * FROM dev_playground.hapag_lloyd_test.stg_vessel_reports_hapag LIMIT 1`

### "Column X not found"
- You mapped a column that doesn't exist
- Check actual column names with: `DESCRIBE TABLE dev_playground.hapag_lloyd_test.stg_vessel_reports_hapag`
- Update `column_mappings` with correct names

---

## 📞 Questions?

If you get stuck:
1. Check the error message carefully
2. Verify Snowflake connection works directly
3. Check column names match exactly (case-sensitive)
4. Ping me with the error!

---

**Next: Once Step 5 passes, we extract the 550 validation rules and build Phase 2! 🚀**
