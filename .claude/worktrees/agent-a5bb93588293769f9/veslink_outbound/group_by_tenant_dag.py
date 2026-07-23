#!/usr/bin/env python3
"""
Snowflake Query & Replay Formatting Tool (CSV Processing Version)
Connects to Snowflake, reads inputs from a CSV file (Tenant, IMO, Reference_ID),
queries the raw reports table row-by-row, extracts external_message_id,
formats it into the replay JSON payload, and appends it to Column E.
"""

import json
import os
import sys
import re
import csv

# Try to import snowflake connector
try:
    import snowflake.connector
except ImportError:
    print("❌ Error: 'snowflake-connector-python' is not installed.")
    print("Please install it using: pip install snowflake-connector-python")
    sys.exit(1)

# Snowflake Connection Constants
SNOWFLAKE_CONFIG = {
    "account": "SIPNVNH-YQ43144",
    "user": "MAYUKH.CHAKRABORTY@ZERONORTH.COM",
    "warehouse": "ETL_WH_XSMALL",
    "database": "prod_customer_data",
    "schema": "veson_outbound",
    "role": "READER",
    "authenticator": "externalbrowser",
}


def get_snowflake_connection():
    """Establishes connection to Snowflake using constant configuration."""
    print("🔌 Connecting to Snowflake...")
    try:
        conn = snowflake.connector.connect(**SNOWFLAKE_CONFIG)
        print("✅ Successfully connected to Snowflake!")
        return conn
    except Exception as e:
        print(f"❌ Connection failed: {e}")
        sys.exit(1)


def main():
    # 1. Ask for the CSV file path
    csv_path = input("Enter the CSV file path (default: table.csv): ").strip()
    if not csv_path:
        csv_path = "/Users/mayukh/Documents/My Repo/veslink_outbound/table.csv"

    if not os.path.exists(csv_path):
        print(f"❌ File not found: {csv_path}")
        sys.exit(1)

    print(f"📖 Reading CSV file: {csv_path}")
    
    # Read rows from CSV
    rows = []
    with open(csv_path, "r", encoding="utf-8-sig") as f:
        reader = csv.reader(f)
        header = next(reader)
        for row in reader:
            if row: # Skip empty rows
                rows.append(row)

    print(f"📊 Found {len(rows)} data rows. Header columns: {header}")

    # Determine column indexes (case-insensitive)
    # Expected columns: Company (Tenant), ID (IMO), Code (Reference ID)
    company_idx = -1
    id_idx = -1
    code_idx = -1

    for idx, col in enumerate(header):
        col_clean = col.lower().strip().replace("_", "").replace(" ", "")
        if "tenant" in col_clean or "company" in col_clean:
            company_idx = idx
        elif "reference" in col_clean or "code" in col_clean:
            code_idx = idx
        elif "imo" in col_clean or col_clean == "id":
            id_idx = idx

    # Validate column mapping
    if company_idx == -1 or id_idx == -1 or code_idx == -1:
        print("❌ Error: Could not automatically map columns from CSV header.")
        print(f"Expected column names matching 'Company'/'Tenant', 'ID'/'IMO', and 'Code'/'Reference ID'.")
        print(f"Actual headers: {header}")
        sys.exit(1)

    print(f"🔍 Mapping indices: Tenant={company_idx}, IMO={id_idx}, Reference ID={code_idx}")

    # Establish connection to Snowflake
    conn = get_snowflake_connection()
    cursor = conn.cursor()

    # Process by grouping by Tenant
    tenant_groups = {}
    for row in rows:
        if len(row) <= max(company_idx, id_idx, code_idx):
            continue
        tenant = row[company_idx].strip()
        if not tenant:
            continue
        if tenant not in tenant_groups:
            tenant_groups[tenant] = []
        tenant_groups[tenant].append(row)

    print(f"📋 Found {len(tenant_groups)} unique tenants in CSV.")

    updated_rows = []

    row_query = """
    select external_message_id
    from prod_customer_data.veson_outbound.VESSEL_REPORTING_RAW_REPORTS_FLATTENED
    where tenant = %s
      and reference_id = %s
      and imo = %s
    qualify(ROW_NUMBER() OVER(PARTITION BY reference_id, imo ORDER BY ingestion_time DESC) = 1)
    """

    try:
        for tenant, group_rows in tenant_groups.items():
            print(f"\n🏢 Processing Tenant: '{tenant}' ({len(group_rows)} row(s))")

            external_message_ids = []
            reference_ids = []
            imos = []

            for row in group_rows:
                reference_id = row[code_idx].strip()
                imo = row[id_idx].strip()

                if not reference_id or not imo:
                    print(f"   ⚠️ Skipping row with missing reference_id or IMO: {row}")
                    continue

                reference_ids.append(reference_id)
                imos.append(imo)

                try:
                    cursor.execute(row_query, [tenant, reference_id, imo])
                    result = cursor.fetchone()
                    if result and result[0] is not None:
                        external_message_ids.append(str(result[0]))
                        print(f"   ✅ ref={reference_id} | imo={imo} → {result[0]}")
                    else:
                        print(f"   ⚠️ No match: ref={reference_id} | imo={imo}")
                except Exception as q_err:
                    print(f"   ⚠️ Query failed for ref={reference_id} imo={imo}: {q_err}")

            print(f"   Total external IDs found: {len(external_message_ids)} / {len(group_rows)}")

            inner_event = {
                "reports-replay": True,
                "tenant": tenant,
                "reference-ids": external_message_ids,
                "external-message-flag": True
            }
            outer_payload = {
                "event": json.dumps(inner_event)
            }
            payload_str = json.dumps(outer_payload)

            updated_rows.append([
                tenant,
                ", ".join(imos),
                ", ".join(reference_ids),
                payload_str
            ])

    finally:
        cursor.close()
        conn.close()
        print("\n🔒 Connection closed.")

    # 4. Write formatted output to a .txt file
    txt_output_path = "table_output.txt"
    print(f"✍️ Writing formatted output to: {txt_output_path}")

    with open(txt_output_path, "w", encoding="utf-8") as f:
        f.write("=" * 80 + "\n")
        f.write("VESLINK OUTBOUND - REPLAY PAYLOAD OUTPUT\n")
        f.write("=" * 80 + "\n\n")

        for idx, row in enumerate(updated_rows, 1):
            tenant, imos, ref_ids, payload = row
            f.write(f"[{idx}] Tenant: {tenant}\n")
            f.write(f"    IMOs          : {imos}\n")
            f.write(f"    Reference IDs : {ref_ids}\n")
            f.write(f"    Ref ID Count  : {len(ref_ids.split(', ')) if ref_ids else 0}\n")
            f.write(f"    Payload       : {payload}\n")
            f.write("-" * 80 + "\n")

        f.write(f"\nTotal Tenants Processed: {len(updated_rows)}\n")

    print("✅ Completed successfully!")
    print(f"ℹ️ Text output saved to '{txt_output_path}'.")

    # Display the first few rows of output for confirmation
    print("\n👀 Preview of the output:")
    for idx, row in enumerate(updated_rows, 1):
        payload_preview = row[3][:85] + "..." if len(row[3]) > 85 else row[3]
        print(f"Tenant {idx}: '{row[0]}' | Reference IDs count: {len(row[2].split(', '))} -> Payload={payload_preview}")


if __name__ == "__main__":
    main()
